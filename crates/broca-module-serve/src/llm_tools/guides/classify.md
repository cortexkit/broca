Asks a decision model one or more questions about one item. The answers are numbers and choices, never text. Use it to sort, filter or grade many items cheaply: call it once per item, from a program or an automation.

**Arguments**

```json
{
  "item": {"state": "The build failed again and nobody has looked at it."},
  "questions": {
    "urgent": {
      "type": "noul",
      "instructions": "Does somebody have to act on this today?"
    },
    "topic": {
      "type": "choice",
      "instructions": "What is the message about?",
      "criteria": {
        "build": "a build or a test run",
        "person": "a question to a person",
        "other": "anything else"
      }
    },
    "clarity": {
      "type": "score",
      "instructions": "How well does the message say what to do?",
      "criteria": ["not at all", "it names the problem", "it names the problem and the next step"]
    }
  },
  "max_cost_usd": 0.01
}
```

- `item.state` is what the questions are about: a string, an object or a list. `item.images` adds pictures where the model takes them. A state longer than the model's context is cut without a notice, so keep it short.
- `questions` has one entry per question. You choose the names (`a-z`, `0-9`, `_`, `-`), and the answers come back under them. Put all questions about one item into one call, so the item is sent only once.
- `max_cost_usd` is required. A call that could cost more is refused before anything is sent.
- `model` is optional. Without it, Model Runner takes the cheapest decision model that is graded for the job.

**The three kinds of question**

| `type` | It asks | `criteria` |
|---|---|---|
| `noul` | yes or no | optional: `{"true": "…", "false": "…"}`, what counts as yes and as no |
| `choice` | which one of these | required: 2 to 255 options, each name with its description |
| `score` | how much | required: a list of 2 to 10 levels, the lowest first |

**Result**

```json
{
  "model": "provider/decision-model",
  "answers": {
    "urgent": {"type": "noul", "noul": 0.93},
    "topic": {
      "type": "choice",
      "choice": "build",
      "probabilities": {"build": 0.97, "person": 0.02, "other": 0.01},
      "confidence": 0.95
    },
    "clarity": {
      "type": "score",
      "score": 1.2,
      "legend": {"0": "not at all", "1": "it names the problem", "2": "it names the problem and the next step"},
      "probabilities": {"0": 0.05, "1": 0.7, "2": 0.25},
      "confidence": 0.6
    }
  },
  "usage": {"input_tokens": 210},
  "cost_usd": 0.0001
}
```

- `noul` is the probability that the answer is yes: 1 is certainly yes, 0 certainly no, and 0.5 means the model can't tell. Set your own limit, for example `answers.urgent.noul > 0.8`.
- `score` is a place on your list of levels, counted from 0. It can lie between two levels.

**Refusals** name the field that is wrong. Each one also says in `detail` what it cost: `no_spend`, `cost_usd`, or `cost_unknown` when that can't be known. If the chat holds private content, the call may wait for the person's approval first.
