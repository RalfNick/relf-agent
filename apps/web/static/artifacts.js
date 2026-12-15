import { renderDiff } from "/review.js";
import { renderPullRequestChecks, syncNotice } from "/checks.js";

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
    if (turn.repair) {
      full.querySelector("summary").textContent = turn.repair.preview ? "本轮增量 diff · 相对合并预览" : "增量 diff · 相对原 PR";
      if (turn.repair.preview) panel.append(syncNotice(turn.repair, element));
    } else if (turn.increment !== undefined) full.querySelector("summary").textContent = "累计 diff · 发布范围";
    panel.append(full);
  }
  if (turn.superseded) panel.append(element("p", "verification", "后续轮次已更新此 worktree，请在最新一轮审阅。"));
  if (turn.publication_status?.pr) panel.append(renderPublishedPR(turn, context));
  else if (turn.repair && exit !== 0) panel.append(element("p", "verification", "测试通过后才能更新原 PR。可接续此 worktree 继续修复。"));
  else if (!turn.superseded && !turn.missing_request && !turn.missing_publication && !archived && (turn.can_review || turn.can_publish)) panel.append(renderPublication(turn, panel, context));
  return panel;
}

function renderPublishedPR(turn, {url, request, element, openRepair, archived}) {
  const publication = turn.publication_status;
  return renderPullRequestChecks({...publication.pr, publishedCommit:publication.commit}, url + "/checks", request, element, archived ? null : openRepair);
}

function renderPublication(turn, panel, context) {
  const { url, request, element, renderControls } = context;
  const repair = turn.repair;
  const section = element("details", "publication-review");
  section.append(element("summary", "", repair ? "审阅并更新 PR #" + repair.number : "审阅并创建 Draft PR"));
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
      if (Boolean(repair) !== Boolean(review.repair) || (repair && (repair.sha !== review.repair.sha || repair.number !== review.repair.number || repair.preview !== review.repair.preview))) {
        throw new Error("修复目标已变化，请重新加载。");
      }
      const access = review.target.visibility === "public" ? "公开仓库" : "非公开仓库";
      const destination = element("p", "publication-destination",
        `${review.target.repository}（${access}）\n${review.target.head} → ${review.target.base}`);
      const files = element("p", "publication-status", `提交文件 ${review.files.join("、")}`);
      const preview = element("details", "pr-preview");
      preview.append(element("summary", "", repair ? "查看本轮变更说明" : "预览 Draft PR 说明"), element("pre", "", review.body));
      const form = element("form", "publication-form");
      const titleLabel = element("label", "", "提交标题");
      const title = element("input", "");
      title.required = true;
      title.maxLength = 120;
      const key = endpoint + "|" + review.review_id;
      const draft = JSON.parse(sessionStorage.getItem(key) || "null");
      title.value = review.title ?? draft?.title ?? "";
      title.disabled = review.state !== "review";
      titleLabel.append(title);
      const messageLabel = element("label", "", "提交说明（可选）");
      const message = element("textarea", "");
      message.rows = 3;
      message.maxLength = 4000;
      message.value = review.message ?? draft?.message ?? "";
      form.oninput = () => {
        if (review.state === "review") sessionStorage.setItem(key, JSON.stringify({title:title.value, message:message.value}));
      };
      message.disabled = review.state !== "review";
      messageLabel.append(message);
      const confirm = element("button", "publish-confirm",
        review.state === "review" ? (repair ? "确认提交并推送到原 PR #" + repair.number : "确认提交、推送并创建 Draft PR") : "继续已确认的发布");
      confirm.type = "button";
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
      // Enter in the title field must never perform a Git write.
      form.addEventListener("submit", event => event.preventDefault());
      confirm.addEventListener("click", async () => {
        if (saving || !form.reportValidity() || !title.value.trim() || (failed && !accept.checked)) return;
        saving = confirm.disabled = true;
        status.textContent = repair ? "正在复核并推送到原 PR…" : "正在提交、推送并创建 Draft PR…";
        try {
          const result = await request(endpoint, {review_id: review.review_id, title: title.value, message: message.value,
            ...(failed ? {accept_failed_tests: true} : {})});
          sessionStorage.removeItem(key);
          turn.publication_status = result;
          renderControls();
          section.replaceWith(renderPublishedPR(turn, context));
        } catch (error) {
          status.textContent = error.message;
          const recovery = await request(endpoint).catch(() => null);
          if (recovery?.pr) {
            sessionStorage.removeItem(key);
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
      body.replaceChildren(destination);
      if (repair) {
        body.append(element("p", "ci-status", "原 PR #" + repair.number + " · " + repair.sha.slice(0,12) + " · 作业 #" + repair.job));
        if (repair.preview) body.append(syncNotice(repair, element));
      }
      body.append(files, preview, form);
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
