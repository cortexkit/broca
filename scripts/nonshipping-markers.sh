#!/usr/bin/env bash
# Staging and placement must enforce the same policy, including directly supplied artifacts.
broca_refuse_nonshipping_markers() { # <artifact> <diagnostic prefix>
    local artifact="$1" prefix="$2" marker label control listing control_s artifact_s artifact_n
    while read -r label marker; do
        control=$(mktemp) || return 2
        printf '%s\n' "$marker" > "$control"
        if ! listing=$(strings "$control"); then
            rm -f "$control"
            echo "$prefix: REFUSING -- $label marker control could not be read." >&2
            return 2
        fi
        rm -f "$control"
        control_s=$(grep -F -c -- "$marker" <<<"$listing" || true)
        if [[ $control_s -eq 0 ]]; then
            echo "$prefix: REFUSING -- strings cannot see the planted $label marker control." >&2
            return 2
        fi
        if ! listing=$(strings "$artifact"); then
            echo "$prefix: REFUSING -- could not read the artifact for the $label check." >&2
            return 2
        fi
        artifact_s=$(grep -F -c -- "$marker" <<<"$listing" || true)
        artifact_n=$(nm -a "$artifact" 2>/dev/null | grep -F -c -- "$marker" || true)
        if [[ $(( artifact_s + artifact_n )) -gt 0 ]]; then
            echo "$prefix: REFUSING -- artifact contains the $label override marker: $marker" >&2
            return 2
        fi
        echo "== $label absent (planted strings control reads $control_s)"
    done <<'MARKERS'
test-clock BROCA_TEST_CLOCK_RETENTION_CLOCK_OVERRIDE_V1
test-harness BROCA_TEST_HARNESS_VIRTUAL_RETRY_WAITS_V1
test-attachments broca-nonshipping-attachments-v1
fs-override BROCA_TEST_FS_OVERRIDE_V1
test-loopback-credentials BROCA_TEST_LOOPBACK_CREDENTIALS_V1
test-hooks BROCA_TEST_HOOKS_RESUME_HELLO_DELAY_V1
test-hooks BROCA_TEST_HOOKS_BILLING_OWNER_V1
test-hooks BROCA_TEST_HOOKS_ENDED_CARDS_V1
test-hooks BROCA_TEST_HOOKS_FOLDER_CONTROLS_V1
test-hooks BROCA_TEST_HOOKS_FOLLOWS_FOLDER_V1
test-clock BROCA_TEST_WITHDRAWAL_CUT
test-clock BROCA_TEST_ANSWER_CHECK_CUTS
test-hooks BROCA_TEST_HOOKS_MID_RUN_MODEL_V1
test-hooks BROCA_TEST_HOOKS_SPEND_REFUSE_V1
test-hooks BROCA_TEST_HOOKS_SPEND_WAIT_V1
test-hooks BROCA_TEST_HOOKS_REPEAT_QUESTION_V1
test-hooks BROCA_TEST_HOOKS_CHECK_PAID_EXTRAS_V1
test-hooks BROCA_TEST_HOOKS_KEY_SEARCH_ROUTING_CUT_V1
test-hooks BROCA_TEST_HOOKS_KEY_SEARCH_REFROZEN_CUT_V1
test-hooks BROCA_TEST_HOOKS_KEY_SEARCH_STARTED_CUT_V1
test-hooks BROCA_TEST_HOOKS_KEY_SEARCH_DISPATCH_CUT_V1
test-hooks BROCA_TEST_HOOKS_SELECTED_TURN_V1
debug-build BROCA_TEST_HOOKS_REPLY_CLEANING_V1
test-hooks BROCA_TEST_HOOKS_BILLING_EVIDENCE_V1
doctor-conformance CORTEXKIT_DOCTOR_CONFORMANCE
doctor-test-presence CORTEXKIT_DOCTOR_TEST_PRESENCE
MARKERS
}
