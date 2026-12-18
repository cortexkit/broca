use std::path::Path;

use cortexkit_doctor::module::CheckError;
use cortexkit_doctor::{Finding, Severity};

use super::{bytes, finding};

const LOW_SPACE: &str = "Little space is free on the disk that holds Model Runner's data, and chats stop saving when it runs out. Free space on this disk.";
const WARNING_BELOW: u64 = 10 * 1024 * 1024 * 1024;
const ERROR_BELOW: u64 = 2 * 1024 * 1024 * 1024;

pub(super) fn checks(root: &Path, root_exists: bool) -> Result<Vec<Finding>, CheckError> {
    if !root_exists {
        return Ok(Vec::new());
    }
    let free = fs2::available_space(root).map_err(|_| CheckError)?;
    Ok(for_free_space(free).into_iter().collect())
}

fn for_free_space(free: u64) -> Option<Finding> {
    let severity = if free < ERROR_BELOW {
        Severity::Error
    } else if free < WARNING_BELOW {
        Severity::Warning
    } else {
        return None;
    };
    Some(finding(
        "disk.low",
        severity,
        LOW_SPACE,
        vec![bytes("free_bytes", free)],
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_disk_has_warning_and_error_thresholds() {
        let warning = for_free_space(WARNING_BELOW - 1).unwrap();
        assert_eq!(warning.id().as_str(), "disk.low");
        assert_eq!(warning.severity(), Severity::Warning);
        assert_eq!(warning.summary(), LOW_SPACE);
        assert_eq!(
            warning.evidence()[0].value(),
            &cortexkit_doctor::EvidenceValue::Bytes(WARNING_BELOW - 1)
        );
        assert_eq!(
            for_free_space(ERROR_BELOW - 1).unwrap().severity(),
            Severity::Error
        );
    }

    #[test]
    fn disk_at_or_above_the_warning_threshold_is_not_reported() {
        assert!(for_free_space(WARNING_BELOW).is_none());
        assert!(for_free_space(WARNING_BELOW + 1).is_none());
        assert_eq!(
            for_free_space(ERROR_BELOW).unwrap().severity(),
            Severity::Warning
        );
    }
}
