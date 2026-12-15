// All API calls are intercepted. This never publishes to GitHub.
async page => {
  const old = "4".repeat(32), next = "5".repeat(32);
  const sha = "a".repeat(40), commit = "b".repeat(40);
  const base = page.url().split("?")[0];
  const pr = {number:7, draft:true, state:"open", url:"https://github.com/example/project/pull/7", head:"work", base:"main", sha};
  const check = {id:"run-23", provider:"GitHub Actions", name:"test", sha, state:"failure", action:{run:42, job:23}};
  const repair = {number:7, repository:"example/project", head:"work", sha, base:"main", job:23};
  const entry = {title:"修复 PR", project:"example/project", mode:"repository", state:"succeeded"};
  const turn = {seq:1,state:"succeeded", text:"BOM", result:"已完成", diff:"diff --git a/a.py b/a.py\n@@ -1 +1 @@\n-1\n+2\n",
    verification:{test_exit:0,test_command:"pytest"}, artifacts:["changes.patch"], worktree:"/demo",can_review:true};
  const request = {plan_id:"bound", repository_id:"one", path:"/demo", text:"修复失败测试",test_command:"pytest", repair};
  let sent, published;
  const handler = route => {
    const req = route.request();
    const url = req.url().split("/api/")[1];
    const respond = json => route.fulfill({json});
    if (url === "sessions") return respond({mode:"demo",repositories:[{id:"one",path:"/demo"}],sessions:[{...entry,id:old},{...entry,id:next}]});
    if (url === "sessions/"+old) return respond({...entry,id:old,read_only:true,turns:[{...turn,publication_status:{pr}}]});
    if (url === "sessions/"+next) return respond({...entry,id:next,turns:[{...turn,repair,publication_status:published}]});
    if (url.endsWith("/checks")) return respond({pr:{...pr,sha:published?commit:sha},checked_at:1,
      checks:[published?{...check,id:"run-24",state:"in_progress",sha:commit}:check]});
    if (url.endsWith("/checks/run-23")) return respond({check,steps:[],warnings:[],annotations:[],log:{text:"private"},
      diagnosis:{pr:7,head:sha,check_sha:sha,check_id:check.id,failed_steps:[1],failed_tests:["test_a.py::test_a"]}});
    if (url.endsWith("/run-23/repair")) {
      const data=req.postDataJSON();
      if (data.head!==sha || data.job!==23 || data.check_sha!==sha) return route.abort();
      if (!data.plan_id) return respond(request);
      sent=data;
      return respond({id:next});
    }
    if (url.endsWith("/publication")) {
      if (req.method()==="GET") return respond({state:"review",target:repair,repair,files:["a.py"],review_id:"hash",body:"本轮修复"});
      if (req.postDataJSON().review_id!=="hash" || published) return route.abort();
      published={pr,commit,state:"published"};
      return respond(published);
    }
    return route.abort();
  };
  const button = name => page.getByRole("button",{name,exact:true});
  const edit = page.getByLabel("修复要求");
  const open = page.getByText("审阅并更新 PR #7",{exact:true});
  await page.route("**/api/**", handler);
  try {
    await page.setViewportSize({width:1400,height:900});
    await page.goto(base+"?chat="+old);
    await button("test").click({timeout:5000});
    await button("生成修复计划").click({timeout:5000});
    await edit.fill("补一条回归测试");
    await page.reload();
    await button("生成修复计划").click({timeout:5000});
    if (await edit.inputValue()!=="补一条回归测试" || sent) throw Error("Draft changed or ran early");
    await button("新建修复任务").click();
    await open.click({timeout:5000});
    if (published || sent?.text!=="补一条回归测试" || sent?.plan_id!=="bound") throw Error("Plan mismatch");
    await page.getByLabel("提交标题").waitFor({timeout:5000});
    if (!await page.locator(".turn-diff").evaluate(el=>el.open)) throw Error("Missing incremental diff");
    await page.getByLabel("提交标题").fill("Cover failure");
    await page.getByLabel("提交标题").press("Enter");
    await page.getByLabel("提交说明（可选）").focus({timeout:1500});
    if (published) throw Error("Pressing Enter in the title pushed changes");
    await page.reload();
    await open.click();
    if (published || await page.getByLabel("提交标题").inputValue()!=="Cover failure") throw Error("Lost confirmation guard");
    await button("确认提交并推送到原 PR #7").click();
    await page.getByText("运行中",{exact:true}).last().waitFor({timeout:5000});
    await page.reload();
    await page.getByText(/bbbbbbbbbbbb/).waitFor({timeout:5000});
    await page.setViewportSize({width:390,height:844});
    if (await page.evaluate(()=>document.body.scrollWidth>innerWidth)) throw Error("Horizontal overflow");
    return "Draft recovery, explicit same-PR confirmation and new SHA checks passed";
  } finally {
    await page.unroute("**/api/**", handler);
  }
}
