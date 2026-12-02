# nucage agent benchmark (OpenCode)

Model: `opencode-go/deepseek-v4.1-flash`. Each task runs in a fresh OpenCode session with only the mock MCP tools enabled.

| Task | direct pass | oc-cm pass | nu pass | direct prompt | oc-cm prompt | nu prompt | direct turns | oc-cm turns | nu turns |
|---|:---:|:---:|:---:|---:|---:|---:|---:|---:|---:|
| pr_triage | yes | yes | yes | 4626 | 4217 | 3922 | 2 | 2 | 3 |
| count_bugs | yes | yes | yes | 4543 | 3552 | 5665 | 2 | 2 | 4 |
| top_committer | yes | yes | yes | 8957 | 16529 | 6741 | 2 | 3 | 4 |
| latest_release | yes | yes | yes | 4485 | 4109 | 6657 | 2 | 2 | 4 |
| code_search | yes | yes | yes | 4334 | 3924 | 8229 | 2 | 2 | 5 |
| busiest_repo | yes | yes | yes | 3959 | 3485 | 7491 | 2 | 2 | 5 |
| **total** | **6/6** | **6/6** | **6/6** | **30904** | **35816** | **38705** | **12** | **13** | **25** |

Prompt-token savings vs direct: OpenCode Code Mode **-15.9%**, nucage **-25.2%**.
