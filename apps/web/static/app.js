import { renderMarkdown } from "/review.js";
import { drafts, renderSessions } from "/sidebar.js";
import { renderArtifacts } from "/artifacts.js";

const $ = (id) => document.getElementById(id);
const prompt = $("prompt");
const executionMode = $("execution-mode");
const repository = $("repository");
const testCommand = $("test-command");
const transcript = $("transcript");
const scrollArea = $("scroll-area");
const terminal = new Set(["succeeded", "failed", "cancelled"]);
const phaseNames = {
  queued: "任务已提交",
  running: "正在处理",
  cancelling: "正在停止",
  cancelled: "任务已停止",
  failed: "任务执行失败",
  waiting_input: "等待输入",
  waiting_approval: "等待审批",
  waiting_reconciliation: "等待任务恢复",
  outcome_unknown: "等待任务恢复",
};
const errors = {
  read_only: "当前服务只能查看这份历史记录，无法执行新任务。",
  worktree_changed: "无法接续上一轮。请核对仓库选择、分支、外部改动和发布状态。",
  session_archived: "会话已归档，恢复后可以继续。",
  invalid_title: "请填写 1 到 80 个字符的会话名称。",
  invalid_prompt: "请输入 1 到 8,000 个字符。",
  not_found: "找不到这个会话或任务。",
  session_binding_mismatch: "当前执行配置与会话不一致。请恢复原配置，或用新配置从原检查重新生成修复计划。",
  session_busy: "这一轮仍在收尾。请稍后再发送。",
  reply_not_resumable: "这条回复暂时无法续写。",
  approval_unavailable: "这项批准请求已处理或已失效。",
  repository_unavailable: "当前服务没有启用仓库任务。",
  publication_unavailable: "这轮任务没有可发布的改动，或当前服务未配置 GitHub 发布。",
  failed_tests_confirmation_required: "请先确认已了解测试失败，再创建草稿。",
  review_changed: "当前 worktree 或确认内容发生变化。请核对已审阅的 diff 和提交说明。",
  invalid_commit_message: "请填写一行不超过 120 个字符的标题，提交说明最多 4,000 字符。",
  github_permission: "GitHub 凭据缺少目标仓库的访问或写入权限。",
  github_remote_required: "需要一个可识别的 GitHub origin。",
  github_unavailable: "GitHub 暂未确认操作。可重新打开审阅并继续同一次发布。",
  base_changed: "原始提交不在目标分支的历史中，无法只发布这份 diff。",
  push_failed: "推送未获确认。可重新打开审阅并继续同一次发布。",
  remote_branch_conflict: "远端分支已指向另一个提交。",
  draft_conflict: "该分支已有另一份 Pull Request。",
  git_operation_failed: "本地 Git 操作失败。请核对 worktree 状态。",
  git_identity_required: "请为此仓库配置 Git 提交姓名和邮箱。",
  pr_changed: "PR、目标分支或失败检查已变化。请刷新检查，重新生成修复计划。",
  repair_repository: "请配置唯一匹配该 PR 的本地仓库，并检查原始发布记录和 GitHub 权限。",
  repair_repository_dirty: "原仓库有未提交改动，请先处理这些改动或选择干净的仓库。",
  merge_unavailable: "GitHub 合并预览尚不可用或已过期。请刷新检查后重试。",
  repair_tests_required: "请先修复未通过的测试，再更新原 PR。",
  checks_unavailable: "暂时无法读取该 PR 的检查状态。",
  check_not_found: "该检查已不在当前提交的检查列表中。",
  idempotency_conflict: "这条消息的请求已被使用。请重新发送。",
};
const planRoles = {
  analyst: "分析 Agent", reviewer: "复核 Agent", writer: "汇总 Agent",
  coding: "Coding Agent", tests: "测试执行", document: "文档 Agent",
};
const planStates = {
  pending: "待执行", queued: "已排队", running: "进行中",
  waiting_approval: "等待批准",
  cancelling: "正在停止", cancelled: "已停止", failed: "失败", succeeded: "已完成",
};

let sessions = [];
let conversation = null;
let selected = null;
let loading = false;
let sending = false;
let stopping = false;
let connected = false;
let view = 0;
let stream = null;
let live = null;
let retry = null;
let newChatMode = "single";
let draftStore;
let indexRequest = 0;
let pollIndex;
function saveDraft() {
  if (loading) return;
  draftStore?.save(selected, prompt.value ? {
    text: prompt.value, mode: executionMode.value,
    repo: repository.value, command: testCommand.value,
    previous: $("reuse-worktree").checked ? conversation?.turns.at(-1)?.seq : null,
  } : null);
}

function loadDraft(sessionId) {
  const draft = draftStore?.read(sessionId);
  prompt.value = draft?.text ?? "";
  if (!sessionId && draft && [...executionMode.options].some(o => o.value === draft.mode && !o.disabled)) {
    newChatMode = draft.mode;
  }
  const settings = conversation?.turns.at(-1)?.repository_input;
  const repo = draft?.repo || settings?.id;
  if (repo) repository.value = repo;
  else repository.selectedIndex = 0;
  testCommand.value = draft?.command ?? settings?.test_command ?? "python -m pytest -q";
  $("reuse-worktree").checked = !!draft?.previous && draft.previous === conversation?.turns.at(-1)?.seq
    && draft.repo === settings?.id;
}


function element(tag, className, text) {
  const node = document.createElement(tag);
  node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function id() {
  return crypto.randomUUID().replaceAll("-", "");
}

function sessionURL(sessionId) {
  return "/api/sessions/" + encodeURIComponent(sessionId);
}

function turnURL(sessionId, seq) {
  return sessionURL(sessionId) + "/turns/" + seq;
}

async function request(url, body) {
  let response;
  try {
    response = await fetch(url, body === undefined ? {} : {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
  } catch {
    throw new Error("连接中断。可以重试本次操作。");
  }
  const data = await response.json();
  if (!response.ok) {
    const error = new Error(errors[data.error] ?? "操作失败。请稍后再试。");
    error.code = data.error;
    throw error;
  }
  return data;
}

function notice(message = "") {
  $("notice").textContent = message;
  $("notice").hidden = !message;
}

function connection(label, ready) {
  $("connection").textContent = label;
  $("connection").parentElement.dataset.ready = ready;
}

async function refreshIndex() {
  const attempt = ++indexRequest;
  clearTimeout(pollIndex);
  const index = await request("/api/sessions");
  if (attempt !== indexRequest) return;
  draftStore = drafts(index.workspace);
  if (index.sessions.some(s => s.busy)) {
    pollIndex = setTimeout(refreshInBackground, 3000);
  }
  sessions = index.sessions;
  const native = executionMode.querySelector('option[value="native"]');
  native.hidden = native.disabled = !index.native_repo;
  if (!index.native_repo && newChatMode === "native") newChatMode = "single";
  const repositories = index.repositories ?? [];
  const mode = executionMode.querySelector('option[value="repository"]');
  mode.hidden = mode.disabled = repositories.length === 0;
  if (mode.disabled && newChatMode === "repository") newChatMode = "single";
  const savedRepository = repository.value;
  repository.replaceChildren(...repositories.map((entry) => {
    const option = element("option", "", entry.path);
    option.value = entry.id;
    return option;
  }));
  if (savedRepository || conversation?.mode === "repository") repository.value = savedRepository;
  connected = true;
  $("model-mode").textContent = index.mode === "demo" ? "本地演示" : index.model;
  if (!stream) connection("本地已连接", true);
  renderSidebar();
  renderControls();
}

function refreshInBackground() {
  refreshIndex().catch(() => {
    if (!stream) connection("正在重连", false);
    clearTimeout(pollIndex);
    pollIndex = setTimeout(refreshInBackground, 5000);
  });
}

function renderSidebar() {
  renderSessions(sessions, selected, select, element);
  $("chat-title").textContent = conversation?.title ?? "新会话";
  $("edit-session").hidden = !conversation || !!conversation.recovered;
}

for (const id of ["session-search", "session-filter", "project-filter"]) {
  $(id).addEventListener("input", renderSidebar);
}
$("edit-session").addEventListener("click", () => {
  $("custom-title").value = conversation.title;
  $("archive").hidden = !!conversation.archived;
  $("archive").disabled = !!activeTurn();
  $("edit-hint").textContent = activeTurn() ? "任务结束后可归档。" : "归档保留历史记录和产物，随时可以恢复。";
  $("session-dialog").showModal();
});
$("dismiss").onclick = () => $("session-dialog").close();
$("session-form").onsubmit = event => {
  event.preventDefault();
  editSession({title: $("custom-title").value.trim()});
};
$("archive").onclick = () => editSession({archived: true});
$("unarchive").onclick = () => editSession({archived: false});

async function editSession(update) {
  if (sending || !conversation) return;
  sending = true;
  renderControls();
  try {
    const result = await request(sessionURL(selected) + "/settings", update);
    Object.assign(conversation, result);
    $("session-dialog").close();
    if ("archived" in update) $("session-filter").value = result.archived ? "archived" : "current";
    renderTranscript();
    await refreshIndex();
  } catch (error) {
    if ($("session-dialog").open) $("edit-hint").textContent = error.message;
    else notice(error.message);
  } finally {
    sending = false;
    renderControls();
  }
}

function address(sessionId, replace = false) {
  const url = new URL(window.location);
  if (sessionId) url.searchParams.set("chat", sessionId);
  else url.searchParams.delete("chat");
  if (url.href !== window.location.href) {
    if (replace) history.replaceState(null, "", url);
    else history.pushState(null, "", url);
  }
}

function closeStream() {
  stream?.close();
  stream = null;
  live = null;
}

function activeTurn() {
  const last = conversation?.turns.at(-1);
  return last && !terminal.has(last.state) ? last : null;
}

function recentFailures(turns) {
  let count = 0;
  for (let i = turns.length - 1; i >= 0 && turns[i].verification?.test_exit; i--) {
    count++;
    if (turns[i].repository_input?.previous_seq !== turns[i-1]?.seq || count >= 3) break;
  }
  return count;
}

$("draft-repair").onclick = () => {
  const last = conversation.turns.at(-1);
  const tests = last.verification.failed_tests ?? [];
  prompt.value = [
    "请在上一轮修改的基础上定位并修复测试失败，保留已通过的行为和现有断言。",
    "上轮测试退出码为 " + last.verification.test_exit + "。",
    ...(tests.length ? ["以下是从日志提取的测试标识，仅供定位。", ...tests] : ["请先复现失败并检查测试环境。"]),
  ].join("\n");
  testCommand.value = last.verification.test_command;
  $("reuse-worktree").checked = true;
  saveDraft();
  renderControls();
  prompt.focus();
};

function renderControls() {
  const active = activeTurn();
  const locked = !!(conversation?.archived || conversation?.read_only);
  $("composer").hidden = locked;
  $("history-banner").hidden = !locked;
  $("unarchive").hidden = !conversation?.archived;
  $("history-text").textContent = conversation?.recovered ? "由发布记录和产物恢复 · 原始对话与执行事件缺失，仅供查看。" : conversation?.archived ? "会话已归档" : "历史任务只读，可查看记录和下载产物。";
  const mode = conversation?.mode ?? newChatMode;
  const repositoryMode = mode === "repository";
  $("repository-fields").hidden = !repositoryMode;
  const last = conversation?.turns.at(-1);
  const reuse = $("reuse-worktree");
  const canReuse = repositoryMode && !locked && !active && last?.state === "succeeded" &&
    last.diff && !last.superseded && !last.publication_status && !last.missing_publication &&
    last.repository_input?.id === repository.value;
  $("reuse-choice").hidden = !canReuse;
  reuse.disabled = !canReuse || sending;
  if (!canReuse) reuse.checked = false;
  $("reuse-choice").title = canReuse ? last.worktree : "";
  const failures = canReuse ? recentFailures(conversation.turns) : 0;
  $("repair-limit").hidden = failures < 3;
  $("draft-repair").hidden = !failures || failures >= 3;
  $("draft-repair").disabled = loading || sending || !!prompt.value;
  $("draft-repair").title = prompt.value ? "请先处理输入框中已有的草稿" : "仅填入草稿，可在发送前编辑";
  repository.disabled = testCommand.disabled = loading || sending || !!active;
  const invalidRepository = repositoryMode && (!repository.value || !testCommand.value.trim());
  $("send").disabled = locked || !connected || loading || sending || !!active || !prompt.value.trim() || invalidRepository;
  $("send").hidden = !!active;
  $("stop").hidden = !active;
  $("stop").disabled = stopping || active?.state === "cancelling";
  $("stop").lastChild.textContent = $("stop").disabled ? " 正在停止" : " 停止";
  executionMode.disabled = loading || sending || !!conversation;
  executionMode.value = mode;
  prompt.maxLength = repositoryMode ? 7400 : 8000;
  const examples = {
    mixed: "例如：修复折扣价示例，运行测试并生成变更说明",
    native: "修复 ParagraphChunker 的换行问题，跑测试并生成变更说明",
    repository: "描述要修复的问题和期望行为…",
  };
  prompt.placeholder = examples[executionMode.value] ?? "给 Agent 发消息…";
  const resume = transcript.querySelector(".continue-reply");
  if (resume) resume.disabled = locked || !connected || loading || sending || !!active;
  const approve = transcript.querySelector(".approve-coding");
  if (approve) approve.disabled = !connected || sending || stopping;
}

function followBottom() {
  scrollArea.scrollTop = scrollArea.scrollHeight;
}

function nearBottom() {
  return scrollArea.scrollHeight - scrollArea.clientHeight - scrollArea.scrollTop < 96;
}

function replyText(turn) {
  if (turn.state !== "succeeded") return turn.partial_text ?? "";
  return typeof turn.result === "string" ? turn.result : JSON.stringify(turn.result, null, 2);
}

function displayedTurns() {
  const replies = [];
  for (const turn of conversation?.turns ?? []) {
    const previous = replies.at(-1);
    if (previous && turn.continued_from === previous.turn.seq) {
      replies[replies.length - 1] = {
        turn, promptText: previous.promptText, prefix: previous.prefix + replyText(previous.turn),
      };
    } else {
      replies.push({ turn, promptText: turn.text, prefix: "" });
    }
  }
  return replies;
}

function planPhase(plan) {
  if (plan.planner_state !== "succeeded") return "正在制定执行计划";
  if (plan.steps.some((step) => step.role === "writer" && step.state === "running")) {
    return "正在汇总结果";
  }
  return "正在执行计划";
}

function renderPlan(plan) {
  const panel = element("section", "execution-plan");
  panel.setAttribute("aria-label", "执行计划");
  const title = element("div", "plan-heading");
  const plannerState = element("span", "plan-state", planStates[plan.planner_state] ?? "等待");
  title.append(element("h3", "", "执行计划"),
    element("span", "planner-label", conversation?.mode === "team" ? "规划 Agent" : "按流程规划"),
    plannerState);
  panel.append(title);
  if (plan.steps.length) {
    const list = element("ol", "plan-steps");
    const roles = new Map(plan.steps.map((step) => [step.id, planRoles[step.role] ?? step.role]));
    for (const step of plan.steps) {
      const item = element("li", "plan-step");
      item.dataset.role = step.role;
      item.dataset.state = step.state;
      const heading = element("div", "plan-step-heading");
      heading.append(element("strong", "", roles.get(step.id)),
        element("span", "plan-state", planStates[step.state] ?? "等待"));
      item.append(heading, element("p", "plan-assignment", step.assignment));
      if (step.depends_on.length) {
        item.append(element("small", "plan-dependencies",
          "依赖 " + step.depends_on.map((id) => roles.get(id)).join("、")));
      }
      list.append(item);
    }
    panel.append(list);
  }
  return panel;
}

const wide = matchMedia("(min-width: 1180px)");
let detailsOpen = true;
function arrangeDetails() {
  const slot = transcript.querySelector("article:last-child .artifact-slot");
  const panel = $("details-content");
  const target = slot?.querySelector(".turn-artifacts") ?? panel.querySelector(".turn-artifacts");
  const available = !!(slot && target && wide.matches);
  const shown = available && detailsOpen;
  $("toggle-details").hidden = !available;
  $("toggle-details").setAttribute("aria-expanded", String(shown));
  $("task-details").hidden = !shown;
  document.querySelector(".workspace").classList.toggle("with-details", shown);
  if (slot && target) (shown ? panel : slot).append(target);
}
wide.addEventListener("change", arrangeDetails);
$("toggle-details").onclick = () => { detailsOpen = !detailsOpen; arrangeDetails(); };
$("close-details").onclick = () => { detailsOpen = false; arrangeDetails(); $("toggle-details").focus(); };

function renderTranscript(scroll = false) {
  $("details-content").replaceChildren();
  const replies = displayedTurns();
  $("welcome").hidden = loading || replies.length !== 0;
  transcript.hidden = !loading && replies.length === 0;
  if (loading) {
    transcript.replaceChildren(element("p", "", "正在载入会话…"));
    arrangeDetails();
    return;
  }
  transcript.replaceChildren(...replies.map(({ turn, promptText, prefix }, index) => {
    const article = element("article", "turn");
    article.dataset.seq = turn.seq;
    const user = element("p", "prompt-bubble", promptText);
    user.setAttribute("aria-label", "你");
    const reply = element("div", "reply");
    const mark = element("span", "reply-mark", "✳");
    mark.setAttribute("aria-hidden", "true");
    const content = element("div", "reply-content");
    const title = element("h2", "", "Relf");
    const status = element("p", "activity", phaseNames[turn.state] ?? "");
    status.hidden = turn.state === "succeeded";
    status.dataset.live = !terminal.has(turn.state);
    const answer = prefix + replyText(turn);
    const text = element("div", "reply-text", answer);
    if (turn.state === "succeeded" && answer) renderMarkdown(text, answer, element);
    text.hidden = !text.textContent;
    content.append(title);
    if (turn.repair) {
      const t = turn.repair;
      content.append(element("p", "repository-target", "修复 PR #" + t.number + " · " + t.head + " @ " + t.sha.slice(0,12) + " · 作业 #" + t.job));
    }
    if (turn.repository_input?.path) {
      content.append(element("p", "repository-target", `仓库 ${turn.repository_input.path}`));
      content.append(element("p", "repository-target", `测试 ${turn.repository_input.test_command}`));
      if (turn.repository_input.previous_seq) content.append(element("p", "repository-target", "接续第 " + turn.repository_input.previous_seq + " 轮的 worktree"));
    }
    if (turn.missing_request || turn.missing_publication) {
      content.append(element("p", "missing-record", "任务文件不完整，部分操作不可用。请检查数据目录或从备份恢复。"));
    }
    if (turn.state === "failed" && turn.error) status.textContent += " · " + turn.error;
    if (turn.plan) content.append(renderPlan(turn.plan));
    content.append(status, text);
    if (turn.artifacts?.length) {
      const slot = element("div", "artifact-slot");
      slot.append(renderArtifacts(turn, {
        url: turnURL(selected, turn.seq), archived: conversation.archived, request, element, renderControls,
        openRepair: repository.options.length ? async sid => {
          saveDraft();
          await select(sid);
          refreshInBackground();
        } : null,
      }));
      content.append(slot);
    }
    if (turn.approval) {
      const approval = element("button", "continue-reply approve-coding", "批准容器执行与仓库修复");
      approval.type = "button";
      approval.addEventListener("click", () => approveCoding(turn));
      content.append(approval);
    }
    if (index === replies.length - 1 && turn.state === "cancelled" && text.textContent.trim()) {
      const resume = element("button", "continue-reply", "继续生成");
      resume.type = "button";
      resume.addEventListener("click", () => continueReply(turn));
      content.append(resume);
    }
    reply.append(mark, content);
    article.append(user, reply);
    return article;
  }));
  arrangeDetails();
  if (live) renderLive();
  if (scroll) followBottom();
}

function renderLive() {
  const article = transcript.querySelector(`[data-seq="${live.seq}"]`);
  if (!article) return;
  const follow = nearBottom();
  const reply = article.querySelector(".reply-text");
  const status = article.querySelector(".activity");
  status.textContent = live.phase;
  reply.textContent = live.prefix + live.text;
  reply.hidden = !reply.textContent;
  if (follow) followBottom();
}

function observe(turn) {
  if (!turn) return;
  const link = new EventSource(turnURL(selected, turn.seq) + "/events");
  stream = link;
  live = {
    seq: turn.seq,
    prefix: displayedTurns().at(-1).prefix,
    text: turn.partial_text ?? "",
    cursor: null,
    phase: turn.approval ? phaseNames.waiting_approval : turn.plan && turn.state !== "cancelling"
      ? planPhase(turn.plan)
      : phaseNames[turn.state] ?? "正在处理",
  };
  link.onopen = () => {
    if (stream === link) connection("实时连接", true);
  };
  link.onerror = () => {
    if (stream === link) connection("正在重连", false);
  };
  link.addEventListener("text", (event) => {
    if (stream !== link || stopping || turn.state === "cancelling") return;
    live.text += JSON.parse(event.data).text;
    live.cursor = event.lastEventId;
    live.phase = "正在生成回复";
    renderLive();
  });
  link.addEventListener("plan", (event) => {
    if (stream !== link) return;
    const { approval, state, ...plan } = JSON.parse(event.data);
    turn.plan = plan;
    if (approval !== undefined && turn.approval?.action_id !== approval?.action_id) {
      turn.approval = approval;
      turn.state = state;
      live.phase = approval ? phaseNames.waiting_approval : planPhase(plan);
      renderTranscript(nearBottom());
      renderControls();
      return;
    }
    const panel = transcript.querySelector(`[data-seq="${turn.seq}"] .execution-plan`);
    panel?.replaceWith(renderPlan(turn.plan));
    if (!stopping && turn.state !== "cancelling") {
      live.phase = turn.approval ? phaseNames.waiting_approval : planPhase(turn.plan);
    }
    renderLive();
  });
  link.addEventListener("progress", (event) => {
    if (stream !== link) return;
    const { phase } = JSON.parse(event.data);
    if (phase === "cancel_applied") {
      turn.state = "cancelling";
      live.phase = "正在停止";
      renderControls();
    } else if (!stopping && turn.state !== "cancelling") {
      if (phase === "model_dispatched") live.phase = "正在生成回复";
      if (phase === "model_response_recorded") live.phase = "正在保存回复";
    }
    renderLive();
  });
  link.addEventListener("gap", () => {
    if (stream !== link || stopping || turn.state === "cancelling") return;
    live.phase = "正在生成回复，完成后显示全文";
    renderLive();
  });
  link.addEventListener("done", (event) => {
    if (stream !== link) return;
    const follow = nearBottom();
    Object.assign(turn, JSON.parse(event.data));
    closeStream();
    stopping = false;
    connection("本地已连接", true);
    renderTranscript(follow);
    renderControls();
    refreshInBackground();
    if (turn.repository_input?.previous_seq && turn.state === "succeeded") {
      const current = view;
      request(sessionURL(selected)).then(data => {
        if (current !== view || conversation?.turns.at(-1) !== turn || data.turns.at(-1)?.seq !== turn.seq) return;
        conversation = data;
        renderTranscript(follow);
        renderControls();
      }).catch(error => { if (current === view) notice(error.message); });
    }
  });
}

function closeMenu() {
  $("sidebar").dataset.open = "false";
  $("menu-toggle").setAttribute("aria-expanded", "false");
}

async function select(sessionId, { updateAddress = true } = {}) {
  if (sending) return;
  const current = ++view;
  closeStream();
  closeMenu();
  stopping = false;
  selected = sessionId;
  $("reuse-worktree").checked = false;
  conversation = null;
  prompt.value = "";
  loading = !!sessionId;
  if (updateAddress) address(sessionId);
  if (connected) connection("本地已连接", true);
  notice();
  renderSidebar();
  renderTranscript();
  renderControls();
  if (!sessionId) {
    loadDraft(null);
    renderControls();
    return;
  }
  try {
    const loaded = await request(sessionURL(sessionId));
    if (current !== view) return;
    conversation = loaded;
    loadDraft(sessionId);
    if (loaded.archived) $("session-filter").value = "archived";
    observe(activeTurn());
  } catch (error) {
    if (current !== view) return;
    selected = null;
    address(null, true);
    notice(error.message);
  } finally {
    if (current === view) {
      loading = false;
      renderSidebar();
      renderTranscript(true);
      renderControls();
    }
  }
}

$("composer").addEventListener("submit", async (event) => {
  event.preventDefault();
  if ($("send").disabled) return;
  const text = prompt.value.trim();
  const payload = { text };
  if ((conversation?.mode ?? newChatMode) === "repository") {
    payload.repository = repository.value;
    payload.test_command = testCommand.value.trim();
    if ($("reuse-worktree").checked) payload.previous_seq = conversation.turns.at(-1).seq;
  }
  const fingerprint = JSON.stringify(payload);
  sending = true;
  renderControls();
  notice();
  try {
    if (!conversation) {
      const created = await request("/api/sessions", { id: id(), mode: newChatMode });
      draftStore.save(null, null);
      selected = created.id;
      saveDraft();
      $("session-filter").value = "current";
      $("session-search").value = "";
      $("project-filter").value = "";
      conversation = { ...created, turns: [] };
      address(selected);
    }
    if (retry?.session !== selected || retry?.fingerprint !== fingerprint) {
      retry = { session: selected, fingerprint, id: id() };
    }
    const turn = await request(sessionURL(selected) + "/turns", { ...payload, id: retry.id });
    retry = null;
    $("reuse-worktree").checked = false;
    conversation.turns = conversation.turns.filter((existing) => existing.seq !== turn.seq);
    conversation.turns.push(turn);
    if (prompt.value.trim() === text) prompt.value = "";
    saveDraft();
    observe(activeTurn());
    renderTranscript(true);
    refreshIndex().then(() => {
      if (!conversation) return;
      conversation.title = sessions.find(({ id }) => id === selected)?.title ?? conversation.title;
      renderSidebar();
    }).catch((error) => notice(error.message));
  } catch (error) {
    if (error.code) retry = null;
    notice(error.message);
    if (error.code === "session_busy") {
      try {
        await reloadConversation();
      } catch (loadError) {
        notice(loadError.message);
      }
    }
  } finally {
    sending = false;
    renderControls();
  }
});

async function reloadConversation() {
  conversation = await request(sessionURL(selected));
  closeStream();
  observe(activeTurn());
  renderTranscript(true);
}

async function approveCoding(turn) {
  if (!connected || sending || stopping || !turn.approval) return;
  sending = true;
  renderControls();
  notice();
  try {
    const result = await request(turnURL(selected, turn.seq) + "/approve", turn.approval);
    closeStream();
    Object.assign(turn, result);
    observe(activeTurn());
    renderTranscript(true);
  } catch (error) {
    notice(error.message);
  } finally {
    sending = false;
    renderControls();
  }
}

async function continueReply(turn) {
  if (!connected || loading || sending || activeTurn()) return;
  sending = true;
  renderControls();
  notice();
  try {
    const continued = await request(turnURL(selected, turn.seq) + "/continue", {});
    conversation.turns.push(continued);
    refreshInBackground();
    observe(activeTurn());
    renderTranscript(true);
  } catch (error) {
    notice(error.message);
    if (error.code === "session_busy" || error.code === "reply_not_resumable") {
      try {
        await reloadConversation();
      } catch (loadError) {
        notice(loadError.message);
      }
    }
  } finally {
    sending = false;
    renderControls();
  }
}

$("stop").addEventListener("click", async () => {
  const turn = activeTurn();
  if (!turn || stopping) return;
  const current = view;
  stopping = true;
  if (live) {
    live.phase = "正在停止";
    renderLive();
  }
  renderControls();
  try {
    const result = await request(turnURL(selected, turn.seq) + "/cancel", {
      cursor: live?.cursor || null,
    });
    if (current !== view || terminal.has(turn.state)) return;
    Object.assign(turn, result);
    if (terminal.has(turn.state)) {
      closeStream();
      connection("本地已连接", true);
      renderTranscript(true);
      refreshInBackground();
    } else if (live) {
      live.phase = phaseNames[turn.state] ?? "正在处理";
      renderLive();
    }
  } catch (error) {
    if (current === view) {
      notice(error.message);
      if (live && turn.state !== "cancelling") {
        live.phase = phaseNames[turn.state] ?? "正在处理";
        renderLive();
      }
    }
  } finally {
    if (current === view) {
      stopping = false;
      renderControls();
    }
  }
});

for (const control of [prompt, repository, testCommand, executionMode]) {
  control.addEventListener("input", saveDraft);
}
prompt.addEventListener("input", renderControls);
repository.addEventListener("change", () => {
  $("reuse-worktree").checked = false;
  renderControls();
  saveDraft();
});
$("reuse-worktree").addEventListener("change", saveDraft);
testCommand.addEventListener("input", renderControls);
executionMode.addEventListener("change", () => {
  newChatMode = executionMode.value;
  renderControls();
});
prompt.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
    event.preventDefault();
    $("composer").requestSubmit();
  }
});
$("new-chat").addEventListener("click", () => {
  select(null);
  prompt.focus();
});
$("menu-toggle").addEventListener("click", () => {
  const open = $("sidebar").dataset.open !== "true";
  $("sidebar").dataset.open = open;
  $("menu-toggle").setAttribute("aria-expanded", open);
});
for (const button of document.querySelectorAll("[data-prompt]")) {
  button.addEventListener("click", () => {
    prompt.value = button.dataset.prompt;
    saveDraft();
    renderControls();
    prompt.focus();
  });
}
window.addEventListener("focus", () => { if (connected) refreshInBackground(); });
window.addEventListener("popstate", () => select(new URLSearchParams(location.search).get("chat"),
  { updateAddress: false }));

try {
  await refreshIndex();
  await select(new URLSearchParams(location.search).get("chat"), { updateAddress: false });
} catch (error) {
  connection("连接失败", false);
  notice(error.message);
}
