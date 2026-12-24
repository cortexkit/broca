use super::*;
use subc_protocol::claim::{ClaimMintReply, ClaimPurpose};
use subc_protocol::{Flags, Frame, FrameType, Priority};

fn control_flags() -> Flags {
    Flags::new(false, Priority::Passive, false)
}

/// Before the serve loop runs, a mint reads the module connection itself: it takes the daemon's
/// answer to its own request, and keeps a frame meant for the serve loop (here a settings change that
/// arrived first), which the loop then reads before anything else on the connection.
#[tokio::test]
async fn a_startup_mint_takes_its_answer_and_keeps_other_frames_for_the_serve_loop() {
    let (module, mut daemon) = tokio::io::duplex(8192);
    let gate = crate::settings::gate::Gate::ungated(subc_protocol::PROTOCOL_VERSION);
    let connection = Arc::new(ModuleConnection::new(Box::new(module), gate));
    let mint = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .call(&ClaimMintRequest::new(ClaimPurpose::SelfConnection))
                .await
        }
    });

    let request = read_frame(&mut daemon).await.unwrap().unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&request.body).unwrap(),
        serde_json::json!({"op": "claim.mint", "purpose": "self"})
    );
    let changed = Frame::build(
        FrameType::Push,
        control_flags(),
        0,
        0,
        7,
        br#"{"op":"config.changed","generation":2}"#.to_vec(),
    )
    .unwrap();
    write_frame(&mut daemon, &changed).await.unwrap();
    let reply = ClaimMintReply::new(
        subc_protocol::claim::Claim::new("CLAIMCLAIMCLAIMCLAIM03"),
        1,
    );
    let answer = Frame::build(
        FrameType::Response,
        control_flags(),
        0,
        0,
        request.header.corr,
        serde_json::to_vec(&reply).unwrap(),
    )
    .unwrap();
    write_frame(&mut daemon, &answer).await.unwrap();

    match mint.await.unwrap().unwrap() {
        MintAnswer::Done(body) => {
            let minted: ClaimMintReply = serde_json::from_slice(&body).unwrap();
            assert_eq!(minted.claim.expose_secret(), "CLAIMCLAIMCLAIMCLAIM03");
        }
        MintAnswer::Refused(error) => panic!("the mint was refused: {error:?}"),
    }
    let (mut reader, _writer) = connection.hand_over().await;
    let kept = read_frame(&mut reader).await.unwrap().unwrap();
    assert_eq!((kept.header.ty, kept.header.corr), (FrameType::Push, 7));
    assert_eq!(kept.body, changed.body);
}

async fn next(daemon: &mut tokio::io::DuplexStream) -> Frame {
    let read = read_frame(daemon);
    broca_test_support::wait_for("a frame from broca", read, String::new)
        .await
        .unwrap()
        .unwrap()
}

fn probe(corr: u64) -> Frame {
    Frame::build(
        FrameType::Request,
        control_flags(),
        0,
        0,
        corr,
        br#"{"op":"health.check"}"#.to_vec(),
    )
    .unwrap()
}

/// The daemon restarts a module that leaves three probes in a row unanswered. So broca answers
/// them from the moment it has its settings, whether or not anything else uses the connection:
/// while nothing is minted, and while a mint waits for its answer. It never says `ok` there, which
/// the daemon would take for being ready.
#[tokio::test]
async fn a_probe_during_the_start_is_answered_as_starting() {
    let (module, mut daemon) = tokio::io::duplex(8192);
    let gate = crate::settings::gate::Gate::ungated(subc_protocol::PROTOCOL_VERSION);
    let connection = Arc::new(ModuleConnection::new(Box::new(module), gate));

    write_frame(&mut daemon, &probe(7)).await.unwrap();
    let answer = next(&mut daemon).await;
    assert_eq!(
        (answer.header.ty, answer.header.corr),
        (FrameType::Response, 7)
    );
    let body: serde_json::Value = serde_json::from_slice(&answer.body).unwrap();
    assert_eq!(body["op"], "health.check");
    assert_eq!(body["status"], "degraded");
    let summary = body["summary"].as_str().unwrap();
    assert!(summary.contains("still starting"), "{summary}");
    assert!(!summary.ends_with('.'), "{summary}");
    assert!(summary.chars().count() <= subc_protocol::session::HEALTH_SUMMARY_MAX_CHARS);

    let mint = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .call(&ClaimMintRequest::new(ClaimPurpose::SelfConnection))
                .await
        }
    });
    let request = read_frame(&mut daemon).await.unwrap().unwrap();
    write_frame(&mut daemon, &probe(8)).await.unwrap();
    let answer = next(&mut daemon).await;
    assert_eq!(answer.header.corr, 8);
    drop(daemon);
    let error = match mint.await.unwrap() {
        Err(error) => error,
        Ok(_) => panic!("nobody answered request {}", request.header.corr),
    };
    assert!(error.contains("the daemon closed"), "{error}");
}

/// The serve loop can take the connection while half a frame has arrived. It reads that frame
/// whole, and answers the probes itself from there on.
#[tokio::test]
async fn the_hand_over_in_the_middle_of_a_frame_loses_no_byte() {
    let (module, mut daemon) = tokio::io::duplex(8192);
    let gate = crate::settings::gate::Gate::ungated(subc_protocol::PROTOCOL_VERSION);
    let connection = ModuleConnection::new(Box::new(module), gate);

    let mut bytes = Vec::new();
    write_frame(&mut bytes, &probe(7)).await.unwrap();
    let whole = bytes.len();
    write_frame(&mut bytes, &probe(8)).await.unwrap();
    let (first, rest) = bytes.split_at(whole + 25);
    daemon.write_all(first).await.unwrap();
    // The answer to the first probe shows that the bytes behind it were read, too.
    let answer = next(&mut daemon).await;
    assert_eq!(answer.header.corr, 7);

    let (mut reader, _writer) = connection.hand_over().await;
    daemon.write_all(rest).await.unwrap();
    let kept = read_frame(&mut reader).await.unwrap().unwrap();
    assert_eq!((kept.header.corr, kept.body), (8, probe(8).body));
}
