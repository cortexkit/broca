use super::*;

pub(crate) const ISSUER: &str = "tracker";
pub(crate) const HOLD: &str = "first-hold";
type Release = (Option<String>, String, Option<String>);

pub(crate) struct Tracker {
    pub(crate) issuer: &'static str,
    pub(crate) placement: bool,
    pub(crate) reply_hold: Option<&'static str>,
    pub(crate) asks: Mutex<Vec<serde_json::Value>>,
    pub(crate) releases: Mutex<Vec<Release>>,
}

impl Default for Tracker {
    fn default() -> Self {
        Self {
            issuer: ISSUER,
            placement: true,
            reply_hold: Some(HOLD),
            asks: Mutex::default(),
            releases: Mutex::default(),
        }
    }
}

impl Tracker {
    pub(crate) fn budget(self: &Arc<Self>) -> RunBudget {
        RunBudget::new(
            self.clone(),
            BindIdentity::new("/fixture", "harness", "chat"),
        )
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn writes_spend_checks(&self) -> bool {
        true
    }

    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }

    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }

    async fn spend_check_owner(&self) -> Option<SpendCheckOwner> {
        Some(SpendCheckOwner {
            issuer: self.issuer.into(),
            instance: None,
            running: true,
            accepts_unpriced: true,
            extends_unpriced: true,
            reports_limits: true,
            approves_runs: true,
            approves_at_placement: self.placement,
        })
    }

    async fn exact_step_verdict(
        &self,
        _: &SpendCheckOwner,
        params: serde_json::Value,
        _: RecheckGuard<'_>,
        _: Instant,
        _: Option<ExactPayer<'_>>,
    ) -> SpendCheckReply {
        self.asks.lock().unwrap().push(params);
        let answer = self.reply_hold.map_or_else(Verdict::allow, |hold| {
            Verdict::allow_with_hold(hold, 60_000)
        });
        SpendCheckReply::Answer(Box::new(answer))
    }

    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("the stand-in only handles exact questions")
    }

    async fn release(&self, _: &str, hold: String) -> bool {
        self.release_at("", hold, "").await
    }

    async fn release_at(&self, _: &str, hold: String, issuer: &str) -> bool {
        self.releases
            .lock()
            .unwrap()
            .push((None, hold, Some(issuer.into())));
        true
    }

    async fn release_ended_run(&self, run: &str, hold: String, issuer: Option<&str>) -> bool {
        self.releases
            .lock()
            .unwrap()
            .push((Some(run.into()), hold, issuer.map(str::to_owned)));
        true
    }
}
