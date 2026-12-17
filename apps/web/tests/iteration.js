// Mock only network responses. No repository, model, or Docker access.
async page => {
  const id = "b".repeat(32);
  const path = page.url().split("?")[0] + "?chat=" + id;
  const entry = {id,title:"增量修复",mode:"repository",project:"core",state:"tests_failed"};
  const repository_input = {id:"one",path:"/repo/core",test_command:"pytest"};
  const turn = {seq:1,repository_input,state:"succeeded",text:"原任务",result:"初次修改",verification:{test_exit:1,test_command:"pytest"},worktree:"/tmp/demo",artifacts:["changes.patch"],diff:"diff --git a/parser.py b/parser.py\n@@ -1 +1 @@\n-old\n+new\n"};
  turn.verification.failed_tests = ["tests/test_a.py::test_bom"];
  const turns = [turn];
  let sent;
  const handler = route => {
    const url=route.request().url();
    if (url.endsWith("/api/sessions")) return route.fulfill({json:{mode:"demo",sessions:[entry],repositories:[{id:"one",path:"/repo/core"},{id:"two",path:"/repo/other"}]}});
    if (url.endsWith(id)) return route.fulfill({json:{...entry,turns}});
    if (url.endsWith("/turns")) {
      sent=route.request().postDataJSON();
      return route.fulfill({json:{...turn, seq:2, text:sent.text, result:"修改完成",repository_input:{...repository_input,previous_seq:1}}});
    }
    return route.abort();
  };
  await page.route("**/api/**",handler);
  try {
    await page.goto(path);
    await page.getByRole("article").waitFor();
    const previous=page.getByRole("checkbox",{name:"继续修改上轮 worktree"});
    if (!await previous.isVisible() || await previous.isChecked()) throw new Error("Worktree reuse needs an explicit choice");
    await previous.check();
    await page.getByLabel("仓库",{exact:true}).selectOption("two");
    if (await previous.isVisible() || await page.locator("#reuse-worktree").isChecked()) throw new Error("Repository switch retained wrong choice");
    await page.getByLabel("仓库",{exact:true}).selectOption("one");
    const draft = page.getByRole("button",{name:"起草修复请求"});
    const prompt = page.getByLabel("消息",{exact:true});
    await draft.click({timeout:3000});
    if (sent || !await previous.isChecked() || !(await prompt.inputValue()).includes("tests/test_a.py::test_bom")) throw new Error("Repair must only draft a request with the failed test");
    await page.reload();
    await previous.waitFor();
    if (!await previous.isChecked() || !(await prompt.inputValue()).includes("test_bom")) throw new Error("Draft lost the intended source turn");
    if (await draft.isEnabled()) throw new Error("A second suggestion could overwrite the draft");
    await page.getByRole("button",{name:"发送消息"}).click();
    await page.getByText("修改完成",{exact:true}).waitFor();
    if (sent?.previous_seq!==1 || sent.repository!=="one" || sent.test_command!=="pytest") throw new Error("Incorrect source turn");
    for (const seq of [2,3]) turns.push({...turn,seq,repository_input:{...repository_input,previous_seq:seq-1}});
    await page.reload();
    await page.getByText("连续两轮修复仍未通过，请人工复核测试日志。").waitFor({timeout:3000});
    if (await draft.isVisible() || !await previous.isVisible()) throw new Error("Guided repairs must stop but manual work should remain available");
    return "Explicit worktree selection, draft recovery and guided repair limit passed";
  } finally {await page.unroute("**/api/**",handler);}
}
