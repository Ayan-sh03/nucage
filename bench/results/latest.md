# nucage benchmark

Tokenizer: `cl100k_base (tiktoken-rs)`. Context tokens = tool schemas + payload (code/call args + results).

| Task | Direct tokens | Nu tokens | JS tokens | Direct turns | Nu/JS turns | Nu pass | JS pass |
|---|---:|---:|---:|---:|---:|:---:|:---:|
| pr_triage | 1574 | 287 | 295 | 1 | 1/1 | yes | yes |
| count_bugs | 1390 | 240 | 184 | 3 | 1/1 | yes | yes |
| top_committer | 5752 | 257 | 248 | 3 | 1/1 | yes | yes |
| latest_release | 1484 | 223 | 222 | 1 | 1/1 | yes | yes |
| code_search | 1359 | 197 | 172 | 1 | 1/1 | yes | yes |
| busiest_repo | 904 | 226 | 215 | 3 | 1/1 | yes | yes |
| **total** | **12463** | **1430** | **1336** | **12** | **6** | **6/6** | **6/6** |

Token savings vs direct MCP: Nushell **88.5%**, JS code mode **89.3%**.
