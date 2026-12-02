# nucage benchmark

Tokenizer: `cl100k_base (tiktoken-rs)`. Context tokens = tool schemas + payload (code/call args + results).

| Task | Direct tokens | Nu tokens | JS tokens | Direct turns | Nu/JS turns | Nu pass | JS pass |
|---|---:|---:|---:|---:|---:|:---:|:---:|
| pr_triage | 1702 | 731 | 293 | 1 | 1/1 | yes | yes |
| count_bugs | 1518 | 684 | 182 | 3 | 1/1 | yes | yes |
| top_committer | 5880 | 701 | 246 | 3 | 1/1 | yes | yes |
| latest_release | 1612 | 667 | 220 | 1 | 1/1 | yes | yes |
| code_search | 1487 | 641 | 170 | 1 | 1/1 | yes | yes |
| busiest_repo | 1032 | 670 | 213 | 3 | 1/1 | yes | yes |
| **total** | **13231** | **4094** | **1324** | **12** | **6** | **6/6** | **6/6** |

Token savings vs direct MCP: Nushell **69.1%**, JS code mode **90.0%**.
