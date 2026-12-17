const $ = id => document.getElementById(id);
const labels = {
  recovered: "只读记录", empty: "未开始", succeeded: "已完成", failed: "执行失败", tests_failed: "测试失败",
  running: "执行中", queued: "已排队", waiting_approval: "待批准", waiting_input: "待输入",
  waiting_reconciliation: "待恢复", outcome_unknown: "待恢复", unavailable: "暂不可用",
  cancelled: "已停止", cancelling: "停止中",
};
const modes = {single: "对话", team: "多 Agent", mixed: "Coding 示例", native: "Codex", repository: "仓库任务"};
const actionNeeded = new Set(["waiting_approval", "waiting_input", "failed", "tests_failed", "outcome_unknown", "waiting_reconciliation", "unavailable"]);

export function renderSessions(sessions, selected, select, element) {
  const projectFilter = $("project-filter");
  const projects = [...new Set(sessions.map(s => s.project).filter(Boolean))];
  const project = projects.includes(projectFilter.value) ? projectFilter.value : "";
  if (JSON.stringify(projects) !== projectFilter.dataset.options) {
    projectFilter.replaceChildren(...["", ...projects].map(path => {
      const option = element("option", "", path ? path.split("/").at(-1) : "全部项目");
      option.value = option.title = path;
      return option;
    }));
    projectFilter.dataset.options = JSON.stringify(projects);
    projectFilter.value = project;
    projectFilter.hidden = !projects.length;
  }
  const query = $("session-search").value.trim().toLowerCase();
  const filter = $("session-filter").value;
  const matched = sessions.filter(s => {
    if (!!s.archived !== (filter === "archived")) return false;
    if (project && project !== s.project) return false;
    if (filter === "busy" && !s.busy) return false;
    if (filter === "attention" && !actionNeeded.has(s.state)) return false;
    return [s.title, s.project, modes[s.mode]].some(part => part?.toLowerCase().includes(query));
  });
  const active = sessions.filter(s => s.busy).length;
  $("list-title").textContent = "会话 · " + matched.length + (active ? "    " + active + " 项进行中" : "");
  $("no-sessions").hidden = !!matched.length;
  $("no-sessions").textContent = sessions.length ? "没有匹配的会话" : "暂无会话";
  const list = $("sessions");
  const signature = JSON.stringify([selected, matched]);
  if (signature === list.dataset.signature) return;
  list.dataset.signature = signature;
  list.replaceChildren(...matched.map(session => {
    const entry = document.createElement("li");
    const button = element("button", "");
    button.type = "button";
    button.title = session.title;
    const title = element("strong", "session-title", session.title);
    const meta = element("span", "session-meta");
    const label = session.project?.split("/").at(-1) || modes[session.mode];
    const state = element("span", "session-state", labels[session.state] ?? "等待中");
    state.dataset.tone = actionNeeded.has(session.state) ? "warning" : session.busy ? "active" : "idle";
    meta.append(element("span", "", label), state);
    button.append(title, meta);
    if (selected === session.id) button.setAttribute("aria-current", "page");
    button.addEventListener("click", () => select(session.id));
    entry.append(button);
    return entry;
  }));
}

export function drafts(workspace) {
  const key = id => "relf:" + workspace + ":draft:" + (id ?? "new");
  return {
    read(id) {
      try { return JSON.parse(sessionStorage.getItem(key(id)) || "null"); }
      catch { return null; }
    },
    save(id, value) {
      try {
        if (value) sessionStorage.setItem(key(id), JSON.stringify(value));
        else sessionStorage.removeItem(key(id));
      } catch { /* Storage can be unavailable in restricted browser profiles. */ }
    },
  };
}
