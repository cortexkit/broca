use super::{bind, plain, Rig};
use crate::store_open::{replacement::prepare, triple};
use broca_protocol::BindIdentity;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Record;
use broca_session_store::session::{Session, SessionView};

mod setup;
mod success;

const AT: u64 = 7;

struct ChatId {
    addr: SessionAddr,
    triple: SessionTriple,
}

impl ChatId {
    fn new(bind: &BindIdentity) -> Self {
        Self {
            addr: SessionAddr(broca_core::session_addr(bind)),
            triple: triple(bind),
        }
    }

    async fn create(&self, rig: &Rig, key: &DeploymentKey) -> Session<LocalBackend> {
        Session::create(
            backend(rig),
            self.addr.clone(),
            self.triple.clone(),
            key,
            false,
        )
        .await
        .unwrap()
    }

    async fn view(&self, rig: &Rig, key: &DeploymentKey) -> SessionView<LocalBackend> {
        Session::view(backend(rig), self.addr.clone(), &self.triple, key)
            .await
            .unwrap()
    }
}

fn backend(rig: &Rig) -> LocalBackend {
    LocalBackend::for_state_root(&rig.class, &rig.root)
}

fn key_a() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32])
}

fn key_b() -> DeploymentKey {
    DeploymentKey::new(2, &[8; 32])
}

fn both_keys() -> DeploymentKey {
    let key = key_a();
    key.set_granted([1, 2].into());
    assert!(key.install(key_b()));
    key
}

async fn boundaries(view: &SessionView<LocalBackend>) -> Vec<(u64, u64)> {
    view.open_log_records()
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(seq, record)| match record {
            Record::RestoreBoundary(boundary) => Some((seq, boundary.at_ms)),
            _ => None,
        })
        .collect()
}
