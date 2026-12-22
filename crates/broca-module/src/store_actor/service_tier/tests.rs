use super::*;

#[test]
fn joins_confirm_the_applied_level_without_readmitting_it() {
    use ServiceTier::{Fast, Flex, Priority, Spot, Standard, Ultrafast};
    for running in [Standard, Fast, Ultrafast, Priority, Flex, Spot] {
        assert_eq!(check_logical_join(None, running.as_str()), Ok(running));
        for requested in [Standard, Fast, Ultrafast, Priority, Flex, Spot] {
            let result = check_logical_join(Some(requested), running.as_str());
            assert_eq!(
                result,
                if requested == running {
                    Ok(running)
                } else {
                    Err(TierProblem::RunTierFixed)
                }
            );
        }
    }
    assert_eq!(
        check_logical_join(None, "future-tier"),
        Err(TierProblem::UnsupportedTier)
    );
}
