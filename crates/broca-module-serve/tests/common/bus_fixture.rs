use std::{
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};

use async_nats::jetstream::{self, consumer, stream};
use base64::{
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
    Engine,
};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{ConnectConfig, NatsConnection};
use cortexkit_bus_testkit::{
    trust::{box_root_id, signer_root_id, unix_now},
    BusOptions, BusServer,
};
use nkeys::KeyPair;
use serde_json::json;
use sha2::{Digest, Sha256};

pub async fn fixture(
    directory: &Path,
) -> Option<(BusServer, NatsConnection, AccountNames, String)> {
    let bus = match BusServer::start(BusOptions {
        directory: Some(directory.to_owned()),
        ..Default::default()
    })
    .await
    {
        Ok(bus) => bus,
        Err(error) => {
            cortexkit_bus_testkit::skip_or_fail(error);
            return None;
        }
    };
    println!("private NATS {}", bus.version);
    let account = KeyPair::new_account().public_key();
    // Testkit's default account has no JetStream quota. Provision only this disposable account.
    let claims = json!({"type":"account","version":2,"signing_keys":[bus.trust.box_root_public()],"limits":{"subs":-1,"data":-1,"payload":-1,"imports":-1,"exports":-1,"wildcards":true,"conn":-1,"leaf":-1,"mem_storage":-1,"disk_storage":-1,"streams":-1,"consumer":-1},"default_permissions":{"pub":{},"sub":{}}});
    std::fs::write(
        bus.dir.join("jwt").join(format!("{account}.jwt")),
        account_jwt(
            &bus.trust.signer.root(&signer_root_id()).pair,
            &account,
            claims,
        ),
    )
    .unwrap();
    let conn = fixture_connection(&bus, &account).await;
    Some((
        bus,
        conn,
        AccountNames::derive("box_broca_test").unwrap(),
        account,
    ))
}

fn account_jwt(signer: &KeyPair, subject: &str, nats: serde_json::Value) -> String {
    let mut claims =
        json!({"jti":"","iat":unix_now()-120,"iss":signer.public_key(),"sub":subject,"nats":nats});
    claims["jti"] = format!("{:X}", Sha256::digest(claims.to_string())).into();
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"ed25519-nkey","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    format!(
        "{input}.{}",
        URL_SAFE_NO_PAD.encode(signer.sign(input.as_bytes()).unwrap())
    )
}

pub async fn fixture_connection(bus: &BusServer, account_public: &str) -> NatsConnection {
    let user = Arc::new(KeyPair::new_user());
    let user_jwt = bus
        .trust
        .user_jwt(&box_root_id(), account_public, &user, unix_now() - 60);
    let config = ConnectConfig::new(user.public_key()).unwrap();
    let options = async_nats::ConnectOptions::with_jwt(user_jwt, move |nonce| {
        let user = user.clone();
        async move { user.sign(&nonce).map_err(async_nats::AuthError::new) }
    });
    NatsConnection::connect(&bus.url, options, config)
        .await
        .unwrap()
}

pub async fn event_stream(conn: &NatsConnection, names: &AccountNames) -> stream::Stream {
    jetstream::new(conn.client())
        .create_stream(stream::Config {
            name: names.streams().event.clone(),
            subjects: vec![names.event_binding()],
            duplicate_window: Duration::from_secs(120),
            ..Default::default()
        })
        .await
        .unwrap()
}

pub async fn event_reader(
    stream: &stream::Stream,
    names: &AccountNames,
    durable: &str,
) -> consumer::PullConsumer {
    let spec = cortexkit_bus_naming::event_consumer_specs(names)
        .unwrap()
        .into_iter()
        .find(|row| row.consumer.durable == durable)
        .unwrap();
    stream
        .create_consumer(consumer::pull::Config {
            durable_name: Some(spec.consumer.durable),
            filter_subjects: spec.consumer.filter_subjects,
            ack_wait: spec.ack_wait,
            max_ack_pending: spec.max_ack_pending,
            ack_policy: consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .unwrap()
}

pub struct CkBusService {
    pub methods: Arc<Mutex<Vec<String>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for CkBusService {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub async fn serve_ckbus(
    connection_file: &Path,
    bus: &BusServer,
    account_public: &str,
    names: &AccountNames,
) -> CkBusService {
    let user = Arc::new(KeyPair::new_user());
    let methods = Arc::new(Mutex::new(Vec::new()));
    let ckbus = FakeCkBus {
        jwt: bus
            .trust
            .user_jwt(&box_root_id(), account_public, &user, unix_now() - 60),
        user,
        acct: names.account().to_string(),
        server_url: bus.url.clone(),
        methods: methods.clone(),
    };
    use subc_protocol::manifest::{
        Concurrency, ManagementOperation, ManagementOperationKind, ModuleManifest, ProviderRole,
    };
    let manifest = ModuleManifest::builder("ckbus", "0.0.0")
        .provides(vec![ProviderRole::ManagementSurface {
            operations: [
                "ckbus.credential",
                "ckbus.credential_renew",
                "ckbus.nonce_sign",
            ]
            .map(|name| ManagementOperation {
                name: name.into(),
                kind: ManagementOperationKind::Mutate,
                description: None,
            })
            .into(),
            config_schema: json!({}),
            observability: Vec::new(),
            identity_scope: Vec::new(),
            concurrency: Concurrency::ModuleManaged,
        }])
        .build();
    let (_, serving) = subc_client_rs::serve_with_handle(connection_file, manifest, ckbus)
        .await
        .expect("register the ckbus stand-in");
    CkBusService {
        methods,
        task: tokio::spawn(async move {
            let _ = serving.await;
        }),
    }
}

/// A disposable, daemon-routed credential service that signs the broker's connect nonce.
struct FakeCkBus {
    user: Arc<KeyPair>,
    jwt: String,
    acct: String,
    server_url: String,
    methods: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl subc_client_rs::ModuleHandler for FakeCkBus {
    async fn handle(
        &self,
        _ctx: subc_client_rs::RequestCtx,
        body: Vec<u8>,
    ) -> subc_client_rs::HandlerOutcome {
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let method = request["method"].as_str().unwrap_or_default().to_string();
        self.methods.lock().unwrap().push(method.clone());
        let public = self.user.public_key();
        let exp = unix_now() + 3600;
        let result = match method.as_str() {
            "ckbus.credential" => json!({
                "jwt": self.jwt,
                "exp": exp,
                "acct": self.acct,
                "inbox_prefix": ConnectConfig::new(public.clone()).unwrap().inbox_prefix(),
                "server_url": self.server_url,
                "credential_public": public,
            }),
            "ckbus.credential_renew" => {
                json!({"jwt": self.jwt, "exp": exp, "credential_public": public})
            }
            "ckbus.nonce_sign" => {
                let nonce = STANDARD
                    .decode(request["params"]["nonce_b64"].as_str().unwrap_or_default())
                    .unwrap_or_default();
                json!({"signature_b64": STANDARD.encode(self.user.sign(&nonce).unwrap())})
            }
            other => {
                return subc_client_rs::HandlerOutcome::Error {
                    code: "unknown_method".into(),
                    message: format!("the ckbus stand-in does not serve {other}"),
                }
            }
        };
        subc_client_rs::HandlerOutcome::Response(
            serde_json::to_vec(&json!({"result": result})).unwrap(),
        )
    }

    async fn on_bind(
        &self,
        _req: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        subc_client_rs::BindDecision::accept()
    }
}
