# Paid extras on a plan's sign-in (`routing/v1`)

Request and answer bodies of `route.account_for` for runners that read
`paid_credits`, recorded from routing's real handlers. All accounts, ids,
readings and times are synthetic.

`paid_credits: true` says that routing chose a plan's sign-in and expects the
provider to charge this work on top of the plan, for example from bought credit.
It is an estimate, not a bill. The member is `true` or absent. It belongs to the
answer that has it: absence clears the mark of an earlier choice, also on the same
sign-in. The rules are in section 9.1.3 of `CONTRACT.md` in the published crate
`cortexkit-role-routing` 0.10.15.

| Sample | What the answer shows |
| --- | --- |
| `01-admission` | A new run on a used-up plan that charges extra, with a hold. A repeat gets the same bytes. |
| `02-admission-caller` | The same with `params.caller`. |
| `03-admission-no-limit` | The same without a limit: the mark stands without a `budget_hold`. |
| `04-run-on-plan` | A run that its plan covers. |
| `05-renewal-extra` | The renewal of run `04` on the same sign-in after the plan was used up. |
| `06-side-question` | A side question of run `04`, with a mark and a hold of its own. |
| `07-renewal-plan` | The next renewal of run `04` after the plan was reset: no mark. |
| `08-offer` | `mode: "continue"` moves another run from a plan to an account that charges extra. |
| `09-resumed-after-offer` | That run's first admission repeated after it used the offer: the offer's sign-in and mark. |

`05` is a new charge. Routing asks the Spending Tracker about it as it asks about
a move to another key (see
[`route-budget-requests-v1.1`](../route-budget-requests-v1.1/README.md)): it
looks for the run's hold and extends it, or places the first one under the run's
own id with a strict placement. An extension's request id has the form that is
given there for a reassignment, with the `admission_id` of the renewal and
`0x01` for the paid extra.

A later renewal only repeats the run's question while the extra stays checked for
that run: the run was admitted with the mark, or its latest marked answer names a
hold that routing knows to be this run's. Otherwise the renewal is asked about as a
new charge again. That is so after an answer without a mark, after a marked one
without a `budget_hold` (there may be no limit, or the Spending Tracker was
silent), and when the latest answer on the pin is about another run of the same
conversation.

Compare the samples with the handlers:

```sh
cargo nextest run --locked -p striatum-module --bin ck-striatum -E 'test(paid_extra_handler_samples_regenerate_byte_for_byte)'
```

Set `UPDATE_ROUTE_PAID_CREDITS_VECTORS=1` on that command to record them and
`SHA256SUMS` again. From this directory, verify the files with
`shasum -a 256 -c SHA256SUMS`.
