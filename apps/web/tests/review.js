// Exercise the complete review UI without permitting remote calls or Git writes.
async page => {
  const check = (ok, message) => { if (!ok) throw new Error(message); };
  const base = page.url().split("?")[0];
  const id = "a".repeat(32);
  const root = "/api/sessions/" + id;
  const repo = "sample/project";
  const pr = {number: 7, draft: true, url: "https://github.com/sample/project/pull/7", head: "work", base: "main", sha: "e".repeat(40)};
  const job = (id, state) => ({id:"run-" + id, state, name:"test (3.12)", provider:"GitHub Actions", sha:pr.sha, action:{run:id + 200, job:id}});
  const checks = [job(1,"cancelled"),job(2,"success"),job(3,"failure")];
  const index = {mode:"demo", sessions:[{id,project:repo,mode:"repository",title:"修复编码",state:"tests_failed"}],repositories:[{id:"one",path:repo}]};
  const turn = {seq:1, text:"修复 UTF-8 BOM 解析", state:"succeeded",
    result:"## 变更说明\n\n- 保留 `UTF-8` 字符\n- 调整 **测试**\n\n```py\nprint('<img src=x>')\n```",
    verification:{test_exit:1,test_command:"pytest"},artifacts:["changes.patch","tests.txt"],worktree:"/project/work",can_review:true,can_publish:false,
    diff:"diff --git a/parser.py b/parser.py\n--- a/parser.py\n+++ b/parser.py\n@@ -28,1 +28,1 @@\n-old\n+new\ndiff --git a/test.py b/test.py\n--- a/test.py\n+++ b/test.py\n@@ -2,1 +2,2 @@\n item\n+test\n"};
  let posted = null;
  const handler = route => {
    const path = route.request().url().split("/api/")[1];
    if (path === "sessions") return route.fulfill({json:index});
    if (path === "sessions/"+id) return route.fulfill({json:{...index.sessions[0],turns:[turn]}});
    if (path.endsWith("/publication")) {
      if (route.request().method() === "POST") {
        posted = route.request().postDataJSON();
        return route.fulfill({json:{pr}});
      }
      return route.fulfill({json:{review_id:"r", target:{repository:repo,head:"work",base:"main"}, files:["parser.py","test.py"], state:"review",body:"测试未通过"}});
    }
    if (path.endsWith("/checks")) return route.fulfill({json:{pr,checks,checked_at:1700000000}});
    if (path.endsWith("/run-3")) return route.fulfill({json:{check:checks[2],steps:[{number:2,name:"pytest",state:"failure"}],annotations:[],warnings:[],log:{text:"AssertionError: BOM"},diagnosis:{pr:7,head:pr.sha,check_sha:pr.sha,check_id:"run-3",failed_steps:[2],pytest_summary:{failed:132,passed:391,errors:3},more_failed_tests:true,failed_tests:["tests/test_encoding.py::test_bom"],truncated:true}}});
    return route.abort();
  };
  await page.setViewportSize({width:1400,height:900});
  await page.route("**/api/**",handler);
  try {
    await page.goto(base + "?chat=" + id);
    await page.getByRole("article").waitFor();
    check(await page.locator(".reply-text h3").count() === 1, "No Markdown heading");
    check(await page.locator(".reply-text img").count() === 0, "Markup executed");
    check(await page.locator(".reply-text pre code").count() === 1, "Missing code block");
    await page.getByText("查看 diff", {exact:true}).click();
    check(await page.locator(".diff-file").count() === 2, "Missing file grouping");
    check(await page.locator(".diff-line.add").count() === 2 && await page.locator(".diff-line.remove").count() === 1, "Incorrect diff");
    check((await page.locator(".diff-line.add").last().textContent()).includes("3"), "Bad hunk new line number");
    await page.getByText("审阅并创建 Draft PR", {exact:true}).click();
    const confirm = page.getByRole("button", {name:"确认提交、推送并创建 Draft PR"});
    await confirm.waitFor();
    check(await confirm.isDisabled(), "Failed tests did not block publication");
    await page.getByLabel("提交标题").fill("Fix parser");
    await page.getByRole("checkbox").check();
    await confirm.click();
    await page.locator(".ci-row").first().waitFor();
    check(posted?.accept_failed_tests === true, "Missing explicit acknowledgment");
    const status = await page.locator(".ci-status").first().textContent();
    check(status.includes("1 失败") && status.includes("1 取消"), "CI status conflated cancellation and failure");
    await page.getByLabel("筛选检查").selectOption("fail");
    check(await page.locator(".ci-row:visible").count() === 1, "Filter failed");
    await page.locator(".ci-row:visible button").click();
    await page.getByText("AssertionError: BOM").waitFor();
    const plan = page.getByRole("region", {name:"排查建议"});
    check((await page.locator(".ci-steps").innerText()).includes("2. pytest · 失败"), "Cannot identify the failed step by number");
    if (!(await plan.innerText({timeout:3000})).includes("tests/test_encoding.py::test_bom") || !(await plan.innerText()).includes(pr.sha.slice(0,12))) throw new Error("Missing CI failure evidence");
    const summary = plan.getByLabel("最近一次失败的 pytest 结果");
    check((await summary.innerText({timeout:3000})).includes("132 失败"), "Missing pytest failure count");
    check((await plan.innerText()).includes("仅列出前"), "Missing identifier limit");
    turn.publication_status = {pr};
    await page.reload();
    await page.getByText("AssertionError: BOM").waitFor();
    check((await summary.innerText({timeout:3000})).includes("3 错误"), "Missing pytest summary after refresh");
    await page.setViewportSize({width:390,height:844});
    check(await page.evaluate(() => document.body.scrollWidth <= innerWidth), "Review page overflows");
    return "Diff, Markdown, publication guard, CI filter, logs and mobile layout passed";
  } finally {
    await page.unroute("**/api/**",handler);
  }
}
