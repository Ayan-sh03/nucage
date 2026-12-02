# nucage agent benchmark (OpenCode)

Model: `opencode-go/deepseek-v4.1-flash`. Each task runs in a fresh OpenCode session with only the mock MCP tools enabled.

| Task | direct pass | oc-cm pass | nu pass | direct prompt | oc-cm prompt | nu prompt | direct turns | oc-cm turns | nu turns |
|---|:---:|:---:|:---:|---:|---:|---:|---:|---:|---:|
| pr_triage | yes | yes | yes | 4626 | 4190 | 3938 | 2 | 2 | 3 |
| **total** | **1/1** | **1/1** | **1/1** | **4626** | **4190** | **3938** | **2** | **2** | **3** |

Prompt-token savings vs direct: OpenCode Code Mode **9.4%**, nucage **14.9%**.
