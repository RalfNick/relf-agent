const failures = new Set(["failure", "error", "timed_out", "action_required", "startup_failure", "stale"]);
const finished = new Set(["success", "cancelled", "skipped", "neutral", "completed", ...failures]);
const labels = {
  success: "通过", failure: "失败", error: "错误", timed_out: "超时", cancelled: "已取消",
  startup_failure: "启动失败", action_required: "需要处理", stale: "已过期", neutral: "中性", skipped: "已跳过",
  completed: "已完成", pending: "等待中", queued: "排队中", in_progress: "运行中", waiting: "等待中",
  requested: "已请求",
};

function tone(state) {
  if (state === "cancelled") return "cancelled";
  if (state === "success") return "pass";
  if (failures.has(state)) return "fail";
  return finished.has(state) ? "idle" : "active";
}

function diagnosisPanel(info, element) {
  const section = element("section", "ci-diagnosis");
  section.setAttribute("aria-label", "排查建议");
  section.append(element("h4", "", "排查建议"));
  const preview = info.check_sha !== info.head;
  const ref = "PR #" + info.pr + " · " + info.head.slice(0, 12) +
    (preview ? " · 合并预览 " + info.check_sha.slice(0, 12) : "");
  section.append(element("p", "ci-status", ref));
  if (info.failed_steps.length) section.append(element("p", "", "先检查失败步骤 " + info.failed_steps.join("、") + "。"));
  if (info.pytest_summary) {
    const summary = element("div", "ci-pytest");
    const title = "最近一次失败的 pytest 结果";
    summary.setAttribute("role", "group");
    summary.setAttribute("aria-label", title);
    summary.append(element("span", "", title));
    const results = {failed:"失败", errors:"错误", passed:"通过", skipped:"跳过", xfailed:"预期失败", xpassed:"意外通过", warnings:"警告", rerun:"重跑", deselected:"未选中"};
    for (const [key, label] of Object.entries(results)) {
      const value = info.pytest_summary[key];
      if (!Number.isSafeInteger(value) || value < 0) continue;
      const count = element("span", "ci-badge", value + " " + label);
      if (key === "failed" || key === "errors") count.dataset.tone = "fail";
      if (key === "passed") count.dataset.tone = "pass";
      summary.append(count);
    }
    section.append(summary);
  }
  if (info.failed_tests.length) {
    section.append(element("p", "", "在相同环境和提交上单独复现以下用例，包含各参数组合。"));
    for (const test of info.failed_tests) section.append(element("code", "", test));
    if (info.more_failed_tests) {
      section.append(element("p", "ci-status", "仅列出前 " + info.failed_tests.length + " 个不同用例。其余用例请查看完整日志。"));
    }
    section.append(element("p", "", "修复后重跑对应作业。若单独执行通过，再核对测试顺序和并发条件。"));
  } else {
    section.append(element("p", "", "未识别到具体的 pytest 用例，请结合步骤、注释和完整日志定位失败原因。"));
  }
  if (info.truncated) section.append(element("p", "ci-status", "建议基于部分日志，失败用例可能不全。"));
  return section;
}

export function renderPullRequestChecks(pr, endpoint, request, element) {
  const section = element("section", "pr-checks");
  section.setAttribute("aria-label", "PR 与 CI");
  const title = element("div", "pr-checks-heading");
  const badge = element("span", "ci-badge", pr.draft ? "草稿" : "已开启");
  function external(url, text, className) {
    const link = element("a", className, text);
    link.href = url;
    link.target = "_blank";
    link.rel = "noopener noreferrer";
    return link;
  }
  const prLink = external(pr.url, `打开 ${pr.draft ? "Draft " : ""}PR #${pr.number}`, "artifact-link draft-link");
  const refresh = element("button", "ci-refresh", "刷新检查");
  refresh.type = "button";
  title.append(element("h3", "", "PR 与 CI"), badge, prLink, refresh);
  const status = element("p", "ci-status", "正在加载检查…");
  status.setAttribute("role", "status");
  const list = element("ul", "ci-list");
  const detail = element("section", "ci-detail");
  detail.setAttribute("aria-label", "检查详情");
  detail.hidden = true;
  const filter = element("select", "ci-filter");
  filter.setAttribute("aria-label", "筛选检查");
  for (const [value, name] of Object.entries({all:"全部检查", fail:"失败或需处理", active:"进行中", cancelled:"已取消", pass:"通过", idle:"其他"})) {
    const option = element("option", "", name);
    option.value = value;
    filter.append(option);
  }
  const empty = element("p", "ci-status", "没有匹配的检查");
  empty.hidden = true;
  function applyFilter() {
    let visible = 0;
    for (const row of list.children) {
      row.hidden = filter.value !== "all" && row.dataset.state !== filter.value;
      if (!row.hidden) visible++;
    }
    empty.hidden = !!visible || filter.value === "all";
  }
  filter.onchange = applyFilter;
  section.append(title, status, filter, list, empty, detail);
  let selection = sessionStorage.getItem(endpoint);
  let loaded = null;
  let detailPending = null;
  let detailRequest = 0;
  let polling = false;
  let timer;
  let interval = 15000;

  async function showDetail(check, head) {
    selection = check.id;
    sessionStorage.setItem(endpoint, selection);
    const attempt = ++detailRequest;
    detailPending = { id: check.id, state: check.state, head };
    detail.hidden = false;
    detail.replaceChildren(element("p", "ci-status", "正在加载检查详情…"));
    try {
      const info = await request(endpoint + "/" + check.id);
      if (attempt !== detailRequest || !section.isConnected) return;
      loaded = { id: check.id, state: info.check.state, head };
      const heading = element("div", "ci-detail-heading");
      const close = element("button", "ci-refresh", "关闭详情");
      close.type = "button";
      close.addEventListener("click", () => {
        ++detailRequest;
        selection = loaded = detailPending = null;
        sessionStorage.removeItem(endpoint);
        detail.hidden = true;
      });
      heading.append(element("h4", "", check.name), close);
      detail.replaceChildren(heading);
      if (check.url) detail.append(external(check.url, "在 GitHub 或 CI 平台查看", "ci-external"));
      const finding = info.diagnosis;
      if (finding && finding.check_id === check.id && finding.pr === pr.number &&
          finding.head === head && finding.check_sha === check.sha) {
        detail.append(diagnosisPanel(finding, element));
      }
      if (info.check.summary) detail.append(element("pre", "ci-output", info.check.summary));
      if (info.steps.length) {
        const steps = element("ul", "ci-steps");
        for (const s of info.steps) {
          const line = element("li", "", `${s.number}. ${s.name} · ${labels[s.state] ?? s.state}`);
          line.dataset.tone = tone(s.state);
          steps.append(line);
        }
        detail.append(steps);
      }
      for (const a of info.annotations) detail.append(element("p", "ci-annotation", `${a.path}:${a.line} · ${a.message}`));
      if (info.log) {
        detail.append(element("h4", "", "GitHub Actions 日志"));
        if (info.log.truncated) detail.append(element("p", "ci-status", "日志预览有限，完整日志见 GitHub。"));
        detail.append(element("pre", "ci-output", info.log.text || "该作业的日志为空。"));
      } else if (info.warnings.includes("check_log_unavailable")) {
        detail.append(element("p", "ci-status", "当前无法读取作业日志，可打开 GitHub 查看。"));
      } else if (!check.action) {
        detail.append(element("p", "ci-status", "此检查的日志由对应的 CI 平台提供。"));
      } else if (!finished.has(info.check.state)) {
        detail.append(element("p", "ci-status", "作业结束后可查看日志。"));
      }
      if (info.warnings.includes("check_annotations_unavailable")) {
        detail.append(element("p", "ci-status", "当前无法读取检查注释。"));
      }
    } catch (error) {
      if (attempt === detailRequest) detail.replaceChildren(element("p", "ci-status", error.message));
    } finally {
      if (attempt === detailRequest) detailPending = null;
    }
  }

  async function update() {
    clearTimeout(timer);
    if (!section.isConnected || polling) return;
    polling = refresh.disabled = true;
    try {
      const data = await request(endpoint);
      if (!section.isConnected) return;
      badge.textContent = data.pr.state === "merged" ? "已合并" : data.pr.state === "closed" ? "已关闭" : data.pr.draft ? "草稿" : "已开启";
      prLink.textContent = `打开 ${data.pr.draft ? "Draft " : ""}PR #${data.pr.number}`;
      const count = { pass: 0, fail: 0, idle: 0, active: 0, cancelled: 0 };
      for (const check of data.checks) count[tone(check.state)]++;
      interval = data.stale ? 60000 : count.active || !data.checks.length ? 15000 : data.pr.state === "open" ? 120000 : 0;
      const summary = data.checks.length ? `${count.pass} 通过 · ${count.fail} 失败 · ${count.cancelled} 取消 · ${count.active} 进行中或等待 · ${count.idle} 其他完成` : "当前提交尚未报告 CI 检查。";
      status.textContent = `${summary}\n${data.pr.head} → ${data.pr.base} · ${data.pr.sha.slice(0, 12)} · 更新于 ${new Date(data.checked_at * 1000).toLocaleString()}` +
        (data.stale ? " · GitHub 暂不可用，显示上次结果" : "") + (data.truncated ? " · 列表已截断" : "");
      list.replaceChildren(...data.checks.map((check) => {
        const row = element("li", "ci-row");
        row.dataset.checkId = check.id;
        row.dataset.state = tone(check.state);
        const select = element("button", "ci-check-name", check.name);
        select.type = "button";
        select.addEventListener("click", () => showDetail(check, data.stale ? null : data.pr.sha));
        const marker = element("span", "ci-badge", labels[check.state] ?? check.state);
        marker.dataset.tone = tone(check.state);
        const ref = check.sha === data.pr.sha ? "分支" : "合并预览";
        const job = check.action ? " · #" + check.action.run + " / " + check.action.job : "";
        row.append(select, element("small", "ci-source", ref + " · " + check.provider + job), marker);
        return row;
      }));
      applyFilter();
      const selected = data.checks.find((check) => check.id === selection);
      const head = data.stale ? null : data.pr.sha;
      const matches = item => item?.id === selected.id && item.state === selected.state && item.head === head;
      if (selected && !matches(detailPending) && (!matches(loaded) || !finished.has(selected.state))) {
        showDetail(selected, head);
      } else if (!selected && selection) {
        ++detailRequest;
        selection = loaded = detailPending = null;
        sessionStorage.removeItem(endpoint);
        detail.hidden = true;
      }
    } catch (error) {
      interval = 60000;
      status.textContent = error.message;
    } finally {
      polling = refresh.disabled = false;
      if (section.isConnected && interval) timer = setTimeout(update, interval);
    }
  }

  refresh.addEventListener("click", update);
  queueMicrotask(update);
  return section;
}
