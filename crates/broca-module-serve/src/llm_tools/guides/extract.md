Reads typed values out of one item, such as a name, an amount or a date. Use it when you know which facts you want and the text holds them. Call it once per item, from a program or an automation.

**Arguments**

```json
{
  "model": "cloudflare-workers-ai/@cf/cloudflare/clairic",
  "item": {"state": "Invoice 2041 from Example Ltd, 14 March 2026, total 1,249.50 EUR, due in 30 days."},
  "fields": {
    "supplier": {"type": "text", "instructions": "Who sent the invoice?"},
    "date": {"type": "date", "instructions": "The date of the invoice"},
    "total": {"type": "number", "decimals": 2, "instructions": "The total amount"},
    "payment_term": {"type": "duration", "unit": "days"}
  },
  "max_cost_usd": 0.01
}
```

- `model` is required. The one in the example is the only model that this tool has.
- `item.state` is the text to read: a string, an object or a list. `item.images` adds pictures. `item.reference_date` (`YYYY-MM-DD`) is the day that words such as "yesterday" count from.
- `fields` has one entry per value. You choose the names, and the answers come back under them.
- `max_cost_usd` is required. A call that could cost more is refused before anything is sent.

**Types of a field:** `text`, `number`, `date`, `time`, `datetime`, `duration`, `list`, `estimate` and `forecast`. Every field may have `instructions`.

| Option | For | Value |
|---|---|---|
| `integer` | `number`, `duration` | `true` for whole numbers only |
| `decimals` | `number`, `duration`, `list` of numbers | 0 to 6 |
| `unit` | `number`, `duration` | a duration takes `seconds`, `minutes`, `hours`, `days`, `weeks`, `months` or `years` |
| `items` | `list`, required | `text`, `number` or `date` |
| `min`, `max` | `estimate`, `forecast`, both required | numbers, or dates as `YYYY-MM-DD` |
| `step` | `estimate`, `forecast` | a number above 0; an `estimate` of a date needs `month` or `year` |
| `scale` | `estimate`, `forecast` of numbers | `linear` or `log` |
| `horizon`, `interval` | `forecast`, both required | 1 to 64 steps, each a `step`, `minute`, `hour`, `day`, `week`, `month`, `quarter` or `year` |
| `null_threshold` | all | above 0, up to 1 |

`estimate` guesses a number that the text doesn't state, and `forecast` a row of them.

**Result**

```json
{
  "answers": {
    "supplier": {"type": "text", "value": "Example Ltd", "confidence": 0.98, "p_null": 0.01},
    "date": {"type": "date", "value": "2026-03-14", "confidence": 0.99, "p_null": 0.01},
    "total": {"type": "number", "value": 1249.5, "confidence": 0.97, "p_null": 0.01},
    "payment_term": {"type": "duration", "value": 30, "unit": "days", "confidence": 0.96, "p_null": 0.02}
  },
  "usage": {"input_tokens": 640},
  "cost_usd": 0.0002
}
```

- `value` is `null` when the item doesn't say it, and `p_null` is the probability of that. Check for `null` before you use a value. A `list` without a match is empty, not `null`.
- `confidence` goes from 0 to 1.

**Refusals** name the field that is wrong. Each one also says in `detail` what it cost: `no_spend`, `cost_usd`, or `cost_unknown` when that can't be known. If the chat holds private content, the call may wait for the person's approval first.
