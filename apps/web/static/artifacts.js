import { renderDiff } from "/review.js";
import { renderPullRequestChecks } from "/checks.js";

export function renderArtifacts(turn, context) {
  const { url, element, archived } = context;
  const panel = element("section", "turn-artifacts");
  panel.setAttribute("aria-label", "任务产物");
  const { test_exit: exit, test_command: command, passed } = turn.verification;
  if (exit === undefined) {
    panel.append(element("p", "verification", `修复前复现失败，修复后 ${passed} 项测试通过`));
  } else {
    const status = exit === 0 ? "测试通过" : `测试未通过（退出码 ${exit}）`;
    panel.append(element("p", "verification", `${status} · ${command}`));
    panel.append(element("p", "worktree-path", turn.worktree));
  }
  const files = turn.increment === undefined ? turn.artifacts : [...turn.artifacts, "increment.patch"];
  for (const filename of files) {
    const link = element("a", "artifact-link", filename);
    link.href = url + "/artifacts/" + encodeURIComponent(filename);
    link.download = filename;
    panel.append(link);
  }
  if (turn.increment !== undefined) {
    const changes = renderDiff(turn.increment, element);
    changes.querySelector("summary").textContent = "本轮改动";
    changes.classList.add("increment");
    panel.append(changes);
  }
  if (turn.diff !== undefined) {
    const full = renderDiff(turn.diff, element);
    if (turn.increment !== undefined) full.querySelector("summary").textContent = "累计 diff · 发布范围";
    panel.append(full);
  }
  if (turn.superseded) panel.append(element("p", "verification", "后续轮次已更新此 worktree，请在最新一轮审阅。"));
  if (turn.publication_status?.pr) panel.append(renderPublishedPR(turn, context));
  else if (!turn.superseded && !turn.missing_request && !turn.missing_publication && !archived && (turn.can_review || turn.can_publish)) panel.append(renderPublication(turn, panel, context));
  return panel;
}

function renderPublishedPR(turn, {url, request, element}) {
  return renderPullRequestChecks(turn.publication_status.pr, url + "/checks", request, element);
}

function renderPublication(turn, panel, context) {
  const { url, request, element, renderControls } = context;
  const section = element("details", "publication-review");
  section.append(element("summary", "", "审阅并创建 Draft PR"));
  const body = element("div", "publication-body");
  section.append(body);
  const endpoint = url + "/publication";
  let saving = false;

  async function showReview() {
    body.replaceChildren(element("p", "publication-status", "正在核对 worktree 和 GitHub 目标…"));
    try {
      const review = await request(endpoint);
      if (review.pr) {
        turn.publication_status = review;
        section.replaceWith(renderPublishedPR(turn, context));
        return;
      }
      const access = review.target.visibility === "public" ? "公开仓库" : "非公开仓库";
      const destination = element("p", "publication-destination",
        `${review.target.repository}（${access}）\n${review.target.head} → ${review.target.base}`);
      const files = element("p", "publication-status", `提交文件 ${review.files.join("、")}`);
      const preview = element("details", "pr-preview");
      preview.append(element("summary", "", "预览 Draft PR 说明"), element("pre", "", review.body));
      const form = element("form", "publication-form");
      const titleLabel = element("label", "", "提交标题");
      const title = element("input", "");
      title.required = true;
      title.maxLength = 120;
      title.value = review.title ?? "";
      title.disabled = review.state !== "review";
      titleLabel.append(title);
      const messageLabel = element("label", "", "提交说明（可选）");
      const message = element("textarea", "");
      message.rows = 3;
      message.maxLength = 4000;
      message.value = review.message ?? "";
      message.disabled = review.state !== "review";
      messageLabel.append(message);
      const confirm = element("button", "publish-confirm",
        review.state === "review" ? "确认提交、推送并创建 Draft PR" : "继续已确认的发布");
      confirm.type = "submit";
      const status = element("p", "publication-status");
      if (review.commit) status.textContent = `已提交 ${review.commit.slice(0, 12)}` + (review.state === "pushed" ? "，已推送" : "");
      status.setAttribute("role", "status");
      form.append(titleLabel, messageLabel);
      const failed = turn.verification.test_exit !== 0;
      const accept = element("input", "");
      if (failed) {
        const warning = element("label", "publish-warning");
        accept.type = "checkbox";
        accept.required = true;
        confirm.disabled = true;
        accept.addEventListener("change", () => { confirm.disabled = saving || !accept.checked; });
        warning.append(accept, '测试未通过（退出码 ' + turn.verification.test_exit + '），我仍要创建 Draft PR');
        form.append(warning);
      }
      form.append(confirm, status);
      form.addEventListener("submit", async (event) => {
        event.preventDefault();
        if (saving || !title.value.trim() || (failed && !accept.checked)) return;
        saving = confirm.disabled = true;
        status.textContent = "正在提交、推送并创建 Draft PR…";
        try {
          const result = await request(endpoint, {review_id: review.review_id, title: title.value, message: message.value,
            ...(failed ? {accept_failed_tests: true} : {})});
          turn.publication_status = result;
          renderControls();
          section.replaceWith(renderPublishedPR(turn, context));
        } catch (error) {
          status.textContent = error.message;
          const recovery = await request(endpoint).catch(() => null);
          if (recovery?.pr) {
            turn.publication_status = recovery;
            section.replaceWith(renderPublishedPR(turn, context));
          }
          else if (recovery && recovery.state !== "review") {
            title.disabled = message.disabled = true;
            confirm.textContent = "继续已确认的发布";
          }
        } finally {
          saving = false;
          confirm.disabled = failed && !accept.checked;
        }
      });
      body.replaceChildren(destination, files, preview, form);
    } catch (error) {
      body.replaceChildren(element("p", "publication-status", error.message));
    }
  }

  section.addEventListener("toggle", () => {
    if (!section.open || saving) return;
    panel.querySelector(".turn-diff:not(.increment)").open = true;
    showReview();
  });
  return section;
}
