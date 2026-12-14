// Render a deliberately small Markdown subset. User/model text only becomes text nodes.
function inline(node, text, element) {
  for (const part of text.split(/(`[^`\n]+`|\*\*[^*\n]+\*\*)/g)) {
    if (part.startsWith("`") && part.endsWith("`") && part.length > 2) {
      node.append(element("code", "", part.slice(1, -1)));
    } else if (part.startsWith("**") && part.endsWith("**") && part.length > 4) {
      node.append(element("strong", "", part.slice(2, -2)));
    } else {
      node.append(part);
    }
  }
}

function codePanel(element, code, language) {
  const block = element("div", "code-panel");
  const copy = element("button", "text-button", "复制代码");
  copy.type = "button";
  copy.onclick = async () => {
    try {
      await navigator.clipboard.writeText(code);
      copy.textContent = "已复制";
    } catch {
      copy.textContent = "请手动复制";
    }
    setTimeout(() => {copy.textContent = "复制代码";}, 2000);
  };
  const bar = element("div", "code-bar");
  bar.append(element("span", "", language || "代码"), copy);
  const pre = element("pre", "");
  pre.append(element("code", "", code));
  block.append(bar, pre);
  return block;
}

export function renderMarkdown(node, content, element) {
  node.replaceChildren();
  const lines = content.split(/\r?\n/);
  let list;
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (line.startsWith("```")) {
      const code = [];
      while (++i < lines.length && !/^```\s*$/.test(lines[i])) code.push(lines[i]);
      node.append(codePanel(element, code.join("\n"), line.slice(3).trim()));
      list = null;
      continue;
    }
    const item = line.match(/^\s*([-*]|\d+\.)\s+(.+)/);
    if (item) {
      const tag = item[1].endsWith(".") ? "ol" : "ul";
      if (list?.localName !== tag) {
        list = element(tag, "");
        if (tag === "ol") list.start = Number.parseInt(item[1], 10);
        node.append(list);
      }
      const child = element("li", "");
      inline(child, item[2], element);
      list.append(child);
      continue;
    }
    list = null;
    if (!line) continue;
    const heading = line.match(/^(#{1,6})\s+(.+)/);
    const part = element(heading ? "h3" : "p", "");
    inline(part, heading ? heading[2] : line, element);
    node.append(part);
  }
}

function renderFile(lines, element) {
  const section = element("details", "diff-file");
  const header = element("summary", "diff-header");
  const body = element("pre", "diff-code");
  let title = lines[0].replace(/^diff --git a\/.+? b\//, "");
  let before = null, after = null, added = 0, removed = 0;
  for (const line of lines) {
    let left = "", right = "", tone = "meta";
    const hunk = line.match(/^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@/);
    if (hunk) {
      before = Number(hunk[1]);
      after = Number(hunk[2]);
      tone = "hunk";
    } else if (before === null) {
      if (line.startsWith("+++ b/")) title = line.slice(6);
      if (line.startsWith("--- a/") && lines.includes("+++ /dev/null")) title = line.slice(6);
    } else if (line.startsWith("+")) {
      added++;
      right = after++;
      tone = "add";
    } else if (line.startsWith("-")) {
      removed++;
      left = before++;
      tone = "remove";
    } else if (line.startsWith(" ")) {
      tone = "context";
      left = before++;
      right = after++;
    }
    const row = element("span", "diff-line " + tone);
    row.append(element("span", "line-number", left), element("span", "line-number", right), element("span", "", line));
    body.append(row);
  }
  header.append(element("span", "", title), element("span", "diff-summary", "+" + added + "  −" + removed));
  section.append(header, body);
  return section;
}

export function renderDiff(text, element) {
  const section = element("details", "turn-diff");
  section.append(element("summary", "", "查看 diff"));
  if (!text) section.append(element("p", "verification", "此 worktree 没有源码改动。"));
  else {
    const files = text.replace(/\n$/, "").split(/\n(?=diff --git )/);
    for (const file of files) {
      const panel = renderFile(file.split("\n"), element);
      panel.open = files.length <= 3;
      section.append(panel);
    }
  }
  return section;
}
