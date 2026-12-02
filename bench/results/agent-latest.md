# nucage agent benchmark (OpenCode)

Model: `opencode-go/deepseek-v4.1-flash`. Each task runs in a fresh OpenCode session with only the mock MCP tools enabled.

| Task | direct pass | oc-cm pass | nu pass | direct prompt | oc-cm prompt | nu prompt | direct turns | oc-cm turns | nu turns |
|---|:---:|:---:|:---:|---:|---:|---:|---:|---:|---:|
| pr_triage | yes | yes | yes | 4632 | 4254 | 3448 | 2 | 2 | 2 |
| count_bugs | yes | yes | yes | 4546 | 3482 | 3531 | 2 | 2 | 2 |
| top_committer | yes | yes | yes | 8957 | 3573 | 6488 | 2 | 2 | 3 |
| latest_release | yes | yes | yes | 4485 | 4077 | 5287 | 2 | 2 | 3 |
| code_search | yes | yes | yes | 4334 | 3924 | 3308 | 2 | 2 | 2 |
| busiest_repo | yes | yes | yes | 3959 | 3486 | 7366 | 2 | 2 | 4 |
| **total** | **6/6** | **6/6** | **6/6** | **30913** | **22796** | **29428** | **12** | **12** | **16** |

Prompt-token savings vs direct: OpenCode Code Mode **26.3%**, nucage **4.8%**.
