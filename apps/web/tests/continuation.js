// Real demo HTTP and SSE. The server should be local, with no live provider.
async page => {
  const button = name => page.getByRole("button", {name, exact:true});
  const reply = page.locator(".reply-text").last();
  const read = () => reply.textContent();
  await page.goto(page.url().split("?")[0]);
  await page.getByLabel("消息", {exact:true}).fill("北极星，逐条解释。".repeat(24));
  await button("发送消息").click();
  let prefix = "";
  const sizes = [];
  for (let n = 0; n < 3; n++) {
    await button("停止").waitFor();
    await page.waitForFunction(size => document.querySelector(".reply-text")?.textContent.length > size, prefix.length);
    const before = await read();
    await button("停止").click();
    await button("继续生成").waitFor();
    const saved = await read();
    if (!saved.startsWith(before) || !saved.startsWith(prefix) || saved.length <= prefix.length) throw new Error("Lost earlier text while stopping");
    await page.reload();
    await button("继续生成").waitFor();
    if (await read() !== saved || await page.getByRole("article").count() !== 1) throw new Error("Reply lost or duplicated on reload");
    prefix = saved;
    sizes.push(saved.length);
    await button("继续生成").click();
  }
  await button("停止").waitFor();
  await button("停止").waitFor({state:"hidden"});
  const answer = await read();
  if (!answer.startsWith(prefix) || answer.length <= prefix.length) throw new Error("Final continuation lost earlier content");
  await page.reload();
  await reply.waitFor();
  if (await read() !== answer) throw new Error("Final reply changed on reload");
  return {saved:sizes, final:answer.length};
}
