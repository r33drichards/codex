# App-server and Python SDK compatibility

Start with the [feature matrix](FEATURES.md) for supported workflows. Use this
inventory to find candidate gaps when updating the native protocol or the guest.

## Reproduce the comparison

From this directory with Python 3.10+ and the [integration dependencies](README.md#build-and-verify)
installed, run the following commands.

```sh
python protocol_inventory.py --check
CODEX_EXEC_PATH=/absolute/path/to/codex python test_compatibility.py native
WASM=target/codex-mcp.webc python test_compatibility.py wasix
```

Set both variables and pass `both` to run the two servers in sequence.
Use a native CLI built from the same checkout for a release comparison.
The [shared test](test_compatibility.py) uses the [SDK's loopback model
fixture](../../../sdk/python/tests/app_server_harness.py), a temporary home
or volume and the checkout's Python client. It checks typed RPC errors, sync and async
text deltas, completion, resume over a fresh connection, restored model input,
interrupting an in-flight turn and a subsequent successful turn. The
[WASIX SDK test](test_multiplex.py) also covers account reads, renaming and search.

## Reading the results

Run `python protocol_inventory.py --write` after changing the wire surface.
Review the diff and the manually reviewed field subsets in
[protocol_inventory.py](protocol_inventory.py). The script takes native names
from [protocol declarations](../../app-server-protocol/src/protocol/common.rs)
and [JSON schemas](../../app-server-protocol/schema/json). It matches quoted
method names in guest Rust sources and extracts direct literal RPCs from
[CodexClient](../../../sdk/python/src/openai_codex/client.py). The async
client shares the underlying transport. Dynamic calls and WASIX-only methods
such as `thread/recovery/get` are outside the native inventory.

**Referenced** means the source mentions the wire name. A name can occur
in forwarding or validation logic alone, and dynamic dispatch can evade
the scan. Confirm behavior with tests before marking a feature complete.
The JSON schemas omit some experimental fields. The reviewed subsets below
cover common entry points and do not measure nested or behavioral parity.

## Known differences

| Area | Client impact |
| --- | --- |
| SDK launch | [wasix_stdio.py](wasix_stdio.py) starts a local Python bridge. `CodexConfig.cwd` and `env` apply to that process. A launch override skips local CLI resolution, schema probing and `config_overrides`. Local paths and subprocesses do not become available to the guest. |
| SDK version checks | The guest reports `codex-mcp-wasix/0.1`. The [SDK version gate](../../../sdk/python/src/openai_codex/_runtime_requirements.py) blocks explicit `include_turns` on resume and fork (wire field `excludeTurns`) and `toolOutput`, `turnTrigger` and `serviceTierForTurn` on start. Read saved history with `thread.read(include_turns=True)`. |
| SDK authentication and goals | Use `login_chatgpt_device_code()` on deployments configured for ChatGPT. Browser login and SDK API-key login are unavailable. API keys come from deployment configuration. Goal helpers depend on missing goal RPCs and notifications. |
| Saved accounts | Experimental device-code `accountSession/add` returns a user code and requires a separate switch. Workspace discovery is unavailable. Switch with no loaded threads, pending searches or pending login on the connection. |
| Provider edits | `modelProvider/config/write` targets the configured gateway and allowlisted routes. Arbitrary provider registration and `modelProvider/default/set` remain outside this API. |
| Initialization | `experimentalApi` and `optOutNotificationMethods` are supported. Client attestation and native gateway OAuth negotiation are absent. The guest accepts the SDK's ID-less `initialized` notification by ignoring it. |
| Thread settings and history | `thread/settings/update` supports model and effort only. Resume keeps the saved selection and permits only compatible defaults for several options. Thread replies use a fixed working directory and sandbox. `thread/loaded/list` and notification delivery are connection-local. |
| Projects and side chats | Project roots are metadata. They do not mount files. Side-chat forks require a paginated source and `threadSource: "tui_side_chat"`. Deleting the parent preserves side chats by default. Unsubscribe from a side chat before explicitly deleting it with the parent. |
| Turns and streaming | Only a subset of native inputs works. See [multimodal limits](MULTIMODAL.md). `turn/steer` queues up to eight inputs per turn. Expect text deltas and completed items. Plan, reasoning and token usage streams are absent. |
| Extensions and MCP | Plugin and skill discovery use mounted content. App lists can be empty. The HTTP MCP catalog is shared by threads on a socket. Status reports no resource templates. See [OAuth and resource limits](MULTI_MCP.md). |
| Errors | A malformed resume ID maps to `InvalidRequestError` (`-32600`) on native and `InvalidParamsError` (`-32602`) on WASIX. WASIX also uses `-32601` for unavailable features and `-32000` for several distinct failures. Check thread state before retrying. A failed turn can carry its error inside `turn/completed` with no standalone `error` notification. |

<!-- Generated below by protocol_inventory.py -->

## Selected field gaps

These are top-level keys from the checked-in JSON schemas outside the
reviewed WASIX subsets. A request field can be ignored, rejected or
restricted to a deployment default. A response field can be absent.

| Native type | Fields requiring attention |
| --- | --- |
| [`ThreadStartParams`](../../app-server-protocol/schema/json/v2/ThreadStartParams.json) | `approvalPolicy`, `approvalsReviewer`, `baseInstructions`, `cwd`, `developerInstructions`, `modelProvider`, `personality`, `sandbox`, `serviceName`, `serviceTier`, `sessionStartSource`, `threadSource` |
| [`ThreadResumeParams`](../../app-server-protocol/schema/json/v2/ThreadResumeParams.json) | `approvalPolicy`, `approvalsReviewer`, `baseInstructions`, `config`, `cwd`, `developerInstructions`, `model`, `modelProvider`, `personality`, `sandbox`, `serviceTier` |
| [`ThreadForkParams`](../../app-server-protocol/schema/json/v2/ThreadForkParams.json) | `approvalPolicy`, `approvalsReviewer`, `baseInstructions`, `config`, `cwd`, `developerInstructions`, `model`, `modelProvider`, `sandbox`, `serviceTier` |
| [`ThreadListParams`](../../app-server-protocol/schema/json/v2/ThreadListParams.json) | `currentAccountOnly`, `originators`, `useStateDbOnly` |
| [`TurnStartParams`](../../app-server-protocol/schema/json/v2/TurnStartParams.json) | `approvalPolicy`, `approvalsReviewer`, `cwd`, `disabledPluginIds`, `parentTurnId`, `personality`, `rootTurnId`, `sandboxPolicy`, `serviceTier`, `serviceTierForTurn`, `summary`, `toolOutput`, `turnTrigger` |
| [`TurnSteerParams`](../../app-server-protocol/schema/json/v2/TurnSteerParams.json) | `clientUserMessageId` |
| [`McpServerOauthLoginParams`](../../app-server-protocol/schema/json/v2/McpServerOauthLoginParams.json) | `clientRegistration`, `environmentId`, `scopes`, `threadId` |
| [`McpResourceReadParams`](../../app-server-protocol/schema/json/v2/McpResourceReadParams.json) | `_meta`, `connectorId`, `environmentId`, `originCallId`, `target`, `threadId` |
| [`McpServerToolCallParams`](../../app-server-protocol/schema/json/v2/McpServerToolCallParams.json) | `_meta`, `environmentId` |
| [`ThreadResumeResponse`](../../app-server-protocol/schema/json/v2/ThreadResumeResponse.json) | `collaborationMode` |
| [`McpResourceReadResponse`](../../app-server-protocol/schema/json/v2/McpResourceReadResponse.json) | `originCallId` |

## Native wire names

### ClientRequest

The scan found 91 of 199 native names.

| Family | Referenced | No reference |
| --- | --- | --- |
| account | `account/login/cancel`, `account/login/start`, `account/logout`, `account/read` | `account/bedrock/checkGovCloudRequirements`, `account/bedrock/discover`, `account/bedrock/setup`, `account/gatewayOAuth/cancel`, `account/gatewayOAuth/login`, `account/gatewayOAuth/read`, `account/gcp/setup`, `account/rateLimitResetCredit/consume`, `account/rateLimits/read`, `account/securitySetup/read`, `account/sendAddCreditsNudgeEmail`, `account/usage/read`, `account/voiceSettings/read`, `account/voiceSettings/write`, `account/workspaceMessages/read` |
| accountSession | `accountSession/add`, `accountSession/list`, `accountSession/switch` | None |
| app | `app/installed`, `app/list` | `app/read` |
| collaborationMode | None | `collaborationMode/list` |
| command | None | `command/exec`, `command/exec/resize`, `command/exec/terminate`, `command/exec/write` |
| config | `config/batchWrite`, `config/mcpServer/reload`, `config/read`, `config/value/write` | None |
| configRequirements | `configRequirements/read` | None |
| environment | None | `environment/add`, `environment/info`, `environment/status` |
| experimentalFeature | `experimentalFeature/list` | `experimentalFeature/enablement/set` |
| externalAgentConfig | None | `externalAgentConfig/detect`, `externalAgentConfig/import`, `externalAgentConfig/import/readHistories`, `externalAgentConfig/import/recordHistory` |
| feedback | None | `feedback/save`, `feedback/upload` |
| fs | None | `fs/copy`, `fs/createDirectory`, `fs/createUniqueDirectory`, `fs/getMetadata`, `fs/readDirectory`, `fs/readFile`, `fs/remove`, `fs/unwatch`, `fs/watch`, `fs/writeFile` |
| fuzzyFileSearch | None | `fuzzyFileSearch/sessionStart`, `fuzzyFileSearch/sessionStop`, `fuzzyFileSearch/sessionUpdate` |
| hooks | `hooks/list` | None |
| marketplace | `marketplace/upgrade` | `marketplace/add`, `marketplace/remove` |
| mcpServer | `mcpServer/event/stream/start`, `mcpServer/event/stream/stop`, `mcpServer/oauth/login`, `mcpServer/resource/read`, `mcpServer/tool/call` | None |
| mcpServerStatus | `mcpServerStatus/list` | None |
| memory | None | `memory/reset`, `memory/status` |
| mock | None | `mock/experimentalMethod` |
| model | `model/list` | None |
| modelProvider | `modelProvider/capabilities/read`, `modelProvider/config/write`, `modelProvider/list` | `modelProvider/default/set` |
| other | `initialize` | `fuzzyFileSearch`, `getAuthStatus`, `getConversationSummary`, `gitDiffToRemote` |
| permissionProfile | `permissionProfile/list` | None |
| plugin | `plugin/install`, `plugin/installed`, `plugin/list`, `plugin/read`, `plugin/reconcile`, `plugin/search`, `plugin/skill/read`, `plugin/uninstall` | `plugin/share/checkout`, `plugin/share/delete`, `plugin/share/list`, `plugin/share/save`, `plugin/share/updateTargets` |
| process | None | `process/kill`, `process/resizePty`, `process/spawn`, `process/writeStdin` |
| project | `project/create`, `project/delete`, `project/import`, `project/list`, `project/move`, `project/read`, `project/update` | None |
| remoteControl | None | `remoteControl/client/list`, `remoteControl/client/revoke`, `remoteControl/disable`, `remoteControl/enable`, `remoteControl/pairing/start`, `remoteControl/pairing/status`, `remoteControl/status/read` |
| review | None | `review/start` |
| rollout | None | `rollout/compress` |
| server | None | `server/diagnostics` |
| skills | `skills/config/write`, `skills/list` | `skills/extraRoots/set` |
| thread | `thread/archive`, `thread/attachment/add`, `thread/attachment/list`, `thread/attachment/remove`, `thread/attachmentOwner/list`, `thread/compact/start`, `thread/delete`, `thread/fork`, `thread/images/read`, `thread/items/list`, `thread/items/read`, `thread/list`, `thread/loaded/list`, `thread/metadata/list`, `thread/metadata/update`, `thread/name/set`, `thread/queue/add`, `thread/queue/delete`, `thread/queue/list`, `thread/queue/reorder`, `thread/queue/start`, `thread/queue/update`, `thread/read`, `thread/readState/update`, `thread/resume`, `thread/revert`, `thread/search`, `thread/search/cancel`, `thread/search/stream`, `thread/search/stream/cancel`, `thread/searchOccurrences`, `thread/section/move`, `thread/settings/update`, `thread/start`, `thread/timeline/list`, `thread/turns/list`, `thread/unarchive`, `thread/unsubscribe` | `thread/approveGuardianDeniedAction`, `thread/backgroundTerminals/clean`, `thread/backgroundTerminals/list`, `thread/backgroundTerminals/terminate`, `thread/decrement_elicitation`, `thread/environment/attach`, `thread/goal/clear`, `thread/goal/get`, `thread/goal/set`, `thread/guardianReview`, `thread/increment_elicitation`, `thread/inject_items`, `thread/memory/read`, `thread/memoryMode/set`, `thread/prediction/request`, `thread/prepareApprovedPlan`, `thread/realtime/appendAudio`, `thread/realtime/appendSpeech`, `thread/realtime/appendText`, `thread/realtime/list`, `thread/realtime/listVoices`, `thread/realtime/start`, `thread/realtime/stop`, `thread/sample`, `thread/sample/cancel`, `thread/shellCommand` |
| threadSection | `threadSection/create`, `threadSection/delete`, `threadSection/list`, `threadSection/update` | None |
| turn | `turn/interrupt`, `turn/start`, `turn/steer` | `turn/settings/update` |
| userVerification | None | `userVerification/cancel`, `userVerification/delete`, `userVerification/enroll`, `userVerification/status`, `userVerification/verify` |
| windowsSandbox | None | `windowsSandbox/readiness`, `windowsSandbox/setupStart` |

### ServerRequest

The scan found 1 of 10 native names.

| Family | Referenced | No reference |
| --- | --- | --- |
| account | None | `account/chatgptAuthTokens/refresh` |
| attestation | None | `attestation/generate` |
| item | None | `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/permissions/requestApproval`, `item/tool/call`, `item/tool/requestUserInput` |
| mcpServer | `mcpServer/elicitation/request` | None |
| other | None | `applyPatchApproval`, `execCommandApproval` |

### ClientNotification

The scan found 0 of 1 native names.

| Family | Referenced | No reference |
| --- | --- | --- |
| other | None | `initialized` |

### ServerNotification

The scan found 29 of 90 native names.

| Family | Referenced | No reference |
| --- | --- | --- |
| account | `account/login/completed`, `account/updated` | `account/gatewayOAuth/changed`, `account/rateLimits/updated` |
| app | None | `app/list/updated` |
| autoApprovalReview | None | `autoApprovalReview/strictReviewRequired` |
| command | None | `command/exec/outputDelta` |
| externalAgentConfig | None | `externalAgentConfig/import/completed`, `externalAgentConfig/import/progress` |
| fs | None | `fs/changed` |
| fuzzyFileSearch | None | `fuzzyFileSearch/sessionCompleted`, `fuzzyFileSearch/sessionUpdated` |
| hook | None | `hook/completed`, `hook/started` |
| item | `item/agentMessage/delta`, `item/completed`, `item/started` | `item/autoApprovalReview/completed`, `item/autoApprovalReview/started`, `item/commandExecution/outputDelta`, `item/commandExecution/terminalInteraction`, `item/fileChange/outputDelta`, `item/fileChange/patchUpdated`, `item/mcpToolCall/progress`, `item/plan/delta`, `item/reasoning/summaryPartAdded`, `item/reasoning/summaryTextDelta`, `item/reasoning/textDelta` |
| mcpServer | `mcpServer/event/stream/notification`, `mcpServer/oauthLogin/completed`, `mcpServer/startupStatus/updated` | None |
| model | None | `model/rerouted`, `model/safetyBuffering/updated`, `model/verification` |
| modelProvider | None | `modelProvider/authRecoveryCompleted`, `modelProvider/authRecoveryStarted` |
| other | `warning` | `configWarning`, `deprecationNotice`, `error`, `guardianWarning` |
| process | None | `process/exited`, `process/outputDelta` |
| project | `project/changed` | None |
| rawResponse | None | `rawResponse/completed` |
| rawResponseItem | None | `rawResponseItem/completed` |
| remoteControl | None | `remoteControl/status/changed` |
| serverRequest | `serverRequest/resolved` | None |
| skills | `skills/changed` | None |
| thread | `thread/archived`, `thread/attachment/updated`, `thread/closed`, `thread/deleted`, `thread/name/updated`, `thread/project/updated`, `thread/queue/changed`, `thread/readState/changed`, `thread/reverted`, `thread/search/partial`, `thread/section/changed`, `thread/settings/updated`, `thread/started`, `thread/status/changed`, `thread/unarchived` | `thread/compacted`, `thread/environment/connected`, `thread/environment/disconnected`, `thread/goal/cleared`, `thread/goal/updated`, `thread/prediction/updated`, `thread/realtime/closed`, `thread/realtime/error`, `thread/realtime/item/completed`, `thread/realtime/item/started`, `thread/realtime/item/transcript/delta`, `thread/realtime/itemAdded`, `thread/realtime/outputAudio/delta`, `thread/realtime/sdp`, `thread/realtime/started`, `thread/realtime/transcript/delta`, `thread/realtime/transcript/done`, `thread/sample/textDelta`, `thread/tokenUsage/updated` |
| turn | `turn/completed`, `turn/started` | `turn/diff/updated`, `turn/moderationMetadata`, `turn/plan/updated` |
| windows | None | `windows/worldWritableWarning` |
| windowsSandbox | None | `windowsSandbox/setupCompleted` |

## Typed Python client

| RPC | CodexClient call site | WASIX reference |
| --- | --- | --- |
| `account/login/cancel` | `account_login_cancel` | Yes |
| `account/login/start` | `account_login_start` | Yes |
| `account/logout` | `account_logout` | Yes |
| `account/read` | `account_read` | Yes |
| `initialize` | `initialize` | Yes |
| `model/list` | `model_list` | Yes |
| `thread/archive` | `thread_archive` | Yes |
| `thread/compact/start` | `thread_compact` | Yes |
| `thread/fork` | `thread_fork` | Yes |
| `thread/goal/clear` | `thread_goal_clear` | Missing |
| `thread/goal/set` | `thread_goal_set` | Missing |
| `thread/list` | `thread_list` | Yes |
| `thread/name/set` | `thread_set_name` | Yes |
| `thread/read` | `thread_read` | Yes |
| `thread/resume` | `thread_resume` | Yes |
| `thread/start` | `thread_start` | Yes |
| `thread/unarchive` | `thread_unarchive` | Yes |
| `turn/interrupt` | `turn_interrupt` | Yes |
| `turn/start` | `_start_turn` | Yes |
| `turn/steer` | `turn_steer` | Yes |

## JSON-RPC error codes

Native constants in [error_code.rs](../src/error_code.rs) include `-32001`, `-32600`, `-32601`, `-32602`, `-32603`.

Numeric literals in the WASIX server include `-32000`, `-32600`, `-32601`, `-32602`, `-32700`.
