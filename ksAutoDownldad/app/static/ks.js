(() => {
  const notice = document.getElementById("notice");
  let noticeTimer;

  function message(text, bad = false) {
    if (!notice) return;
    notice.textContent = text;
    notice.hidden = false;
    notice.style.borderColor = bad ? "#9d4e4e" : "#456";
    clearTimeout(noticeTimer);
    noticeTimer = setTimeout(() => notice.hidden = true, 6000);
  }

  async function api(url, options = {}) {
    const response = await fetch(url, options);
    const data = await response.json();
    if (!response.ok || data.ok === false) throw new Error(data.error || response.statusText);
    return data;
  }

  function openPreview(url, isVideo) {
    const dialog = document.getElementById("preview-dialog");
    const content = dialog.querySelector("div");
    const full = document.createElement(isVideo ? "video" : "img");
    full.src = url;
    if (isVideo) {
      full.controls = true;
      full.controlsList = "nodownload noplaybackrate";
      full.autoplay = true;
    }
    content.replaceChildren(full);
    dialog.showModal();
  }

  function parseForm(form) {
    const data = {};
    for (const element of form.elements) {
      if (!element.name) continue;
      const value = element.type === "checkbox" ? element.checked : element.value;
      if (Object.hasOwn(data, element.name)) {
        if (!Array.isArray(data[element.name])) data[element.name] = [data[element.name]];
        data[element.name].push(value);
      } else data[element.name] = value;
    }
    return data;
  }

  async function postForm(form, action) {
    if (form.dataset.linkId) {
      action.kind = "verify";
      action.entries = [{id: form.dataset.linkId, anchor: form.dataset.anchor, chosen: action.chosen}];
      delete action.chosen;
      return api("/api/library/jobs", {method: "POST", headers: {"Content-Type":"application/json"},
        body: JSON.stringify(action)});
    }
    return api(form.dataset.post, {method: "POST", headers: {"Content-Type":"application/json"}, body: JSON.stringify(action)});
  }

  function updateTracking(form, result) {
    const card = form.closest("article");
    const selection = card.querySelector("[data-track-selection]");
    const checkbox = selection.querySelector("input");
    const schedule = card.querySelector("[data-track-schedule]");
    const tracking = result.tracking === "track";
    selection.hidden = schedule.hidden = !tracking;
    schedule.textContent = result.schedule;
    if (!tracking && checkbox.checked) {
      checkbox.checked = false;
      checkbox.dispatchEvent(new Event("change", {bubbles: true}));
    }
  }

  document.addEventListener("submit", async event => {
    const form = event.target;
    if (form.id === "recall-form") return;
    if (!form.matches("[data-post]") && !form.matches("[data-link-id]")) return;
    event.preventDefault();
    const tracking = form.hasAttribute("data-tracking");
    const button = form.querySelector("button");
    if (tracking && button.disabled) return;
    const action = parseForm(form);
    if (form.id === "pending-batch") {
      action.ids = [...form.querySelectorAll('input[name="ids"]:checked')].map(input => input.value);
    }
    if (tracking) button.disabled = form.elements.value.disabled = true;
    try {
      const result = await postForm(form, action);
      message(result.message || "已保存");
      if (tracking) updateTracking(form, result);
      else if (result.url) location.assign(result.url);
      else if (form.dataset.reload !== undefined) location.reload();
    } catch (error) { message(error.message, true); }
    finally {
      if (tracking) button.disabled = form.elements.value.disabled = false;
    }
  });

  document.addEventListener("change", event => {
    if (!event.target.matches("[data-select-all]")) return;
    const form = event.target.form;
    form?.querySelectorAll('input[name="ids"]').forEach(input => { input.checked = event.target.checked; });
  });

  document.addEventListener("click", async event => {
    const button = event.target.closest("button");
    if (!button) return;
    if (button.hasAttribute("data-refresh")) {
      const card = button.closest("article, .task-row");
      const grid = card?.querySelector(".media-grid");
      if (!grid) return;
      pendingPreviews.delete(grid);
      pendingPreviews.set(grid, true);
      queuePreviews();
      return;
    }
    if (button.hasAttribute("data-close")) {
      document.getElementById("preview-dialog").close();
      return;
    }
    if (button.dataset.action) {
      event.preventDefault();
      if (button.dataset.confirm && !window.confirm(button.dataset.confirm)) return;
      try {
        const result = await api(button.dataset.action, {method: "POST", headers: {"Content-Type":"application/json"},
          body: JSON.stringify(JSON.parse(button.dataset.payload || "{}"))});
        message(result.message || "已完成");
        if (result.url) location.assign(result.url);
        else if (button.dataset.reload !== undefined) location.reload();
      } catch (error) { message(error.message, true); }
    }
  });

  const pendingPreviews = new Map();
  const activePreviews = new Set();
  const maxPreviewLists = 2;

  function queuePreviews() {
    for (const [grid, refresh] of pendingPreviews) {
      if (activePreviews.size >= maxPreviewLists) break;
      pendingPreviews.delete(grid);
      if (activePreviews.has(grid) || (!refresh && grid.dataset.loaded)) continue;
      activePreviews.add(grid);
      loadPreviews(grid).finally(() => {
        activePreviews.delete(grid);
        queuePreviews();
      });
    }
  }

  async function loadPreviews(grid) {
    const card = grid.closest("article, .task-row");
    const refresh = card?.querySelector("[data-refresh]");
    if (!refresh) return;
    refresh.disabled = true;
    try {
      const query = new URLSearchParams();
      if (grid.dataset.limit) query.set("limit", grid.dataset.limit);
      grid.querySelectorAll("button").forEach(button => query.append("skip", button.title));
      const response = await api("/api/library/previews/" + encodeURIComponent(grid.dataset.author) + "?" + query);
      const tiles = document.createDocumentFragment();
      for (const item of response.items) {
        const button = document.createElement("button");
        button.type = "button";
        button.title = item.name;
        button.dataset.mediaUrl = item.url;
        if (item.video) button.dataset.video = "";
        button.append(previewImage(item.thumbnail, item.name));
        tiles.append(button);
      }
      grid.replaceChildren(response.items.length ? tiles : (response.message || "没有媒体预览"));
    } catch (error) {
      if (!grid.querySelector("button")) grid.textContent = "预览加载失败";
      message(error.message, true);
    } finally {
      grid.dataset.loaded = "1";
      refresh.disabled = false;
    }
  }

  function previewImage(url, label) {
    const image = document.createElement("img");
    image.alt = label;
    image.loading = "lazy";
    image.decoding = "async";
    image.src = url;
    return image;
  }

  document.getElementById("preview-dialog")?.addEventListener("close", event => {
    event.target.querySelector("div").replaceChildren();
  });

  document.addEventListener("click", event => {
    const tile = event.target.closest("button[data-media-url]");
    if (tile) openPreview(tile.dataset.mediaUrl, tile.hasAttribute("data-video"));
  });
  document.addEventListener("error", event => {
    const image = event.target;
    if (!image.matches?.("button[data-media-url] img")) return;
    image.replaceWith(document.createTextNode(
      image.closest("button").hasAttribute("data-video") ? "播放视频" : "查看原图"
    ));
  }, true);

  const mediaGrid = [...document.querySelectorAll(".media-grid:not(.timeline)")];
  if ("IntersectionObserver" in window) {
    const observer = new IntersectionObserver(entries => {
      for (const {target, isIntersecting} of entries) {
        if (target.dataset.loaded || activePreviews.has(target) || pendingPreviews.get(target)) continue;
        if (isIntersecting) pendingPreviews.set(target, false);
        else pendingPreviews.delete(target);
      }
      queuePreviews();
    });
    mediaGrid.forEach(grid => observer.observe(grid));
  } else {
    for (const grid of mediaGrid) grid.textContent = "点击「换一组」加载预览";
  }

  document.getElementById("inspect-folders")?.addEventListener("click", async () => {
    try {
      const data = await api("/api/library/folders", {method:"POST",headers:{"Content-Type":"application/json"},
        body:JSON.stringify({root:document.getElementById("folder-root").value})});
      const area = document.getElementById("folder-list");
      area.replaceChildren();
      for (const row of data.entries) {
        const label = document.createElement("label");
        const checkbox = document.createElement("input");
        checkbox.type = "checkbox"; checkbox.name = "recall-folder"; checkbox.checked = !row.conflict && Boolean(row.existing);
        checkbox.dataset.id = row.id; checkbox.dataset.folder = row.folder;
        checkbox.dataset.anchor = row.anchor; checkbox.dataset.conflict = row.conflict;
        const text = document.createElement("span");
        text.textContent = row.id + " · " + row.folder +
          (row.conflict ? " · 目录或档案冲突，需核对" : "") +
          (row.last_checked ? " · 旧检查时间 " + row.last_checked : "");
        label.append(checkbox,text); area.append(label);
      }
      if (!data.entries.length) area.textContent = "没有发现可识别的博主目录";
    } catch(error) { message(error.message,true); }
  });

  const likes = document.getElementById("likes-form");
  if (likes) {
    const scope = likes.elements.likes_scope;
    const count = likes.querySelector("[data-likes-count]");
    const range = likes.querySelector("[data-likes-range]");
    const syncScope = () => {
      const firstN = scope.value === "first_n";
      count.hidden = likes.elements.count.disabled = !firstN;
      range.hidden = likes.elements.start.disabled = likes.elements.end.disabled = firstN;
    };
    scope.addEventListener("change", syncScope);
    syncScope();
  }

  const recall = document.getElementById("recall-form");
  recall?.addEventListener("submit", event => {
    event.preventDefault();
    event.stopPropagation();
    const selected = [...document.querySelectorAll('input[name="recall-folder"]:checked')].map(item =>
      ({id:item.dataset.id,folder:item.dataset.folder,anchor:item.dataset.anchor,use_folder:true}));
    const ids = parseForm(recall).ids.split(/[\s,，]+/).filter(Boolean).map(id => ({id}));
    if (selected.length || ids.length) {
      const data = parseForm(recall);
      data.kind = "recall"; data.entries = selected.concat(ids); delete data.ids;
      api(recall.dataset.post,{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify(data)})
        .then(result => location.assign(result.url)).catch(error => message(error.message,true));
    } else message("请填写 ID 或勾选旧目录", true);
  });

  const trackingRun = document.getElementById("tracking-run");
  if (trackingRun) {
    const dialog = document.getElementById("tracking-dialog");
    const form = document.getElementById("tracking-batch");
    const feedback = document.getElementById("tracking-feedback");
    const selectedAuthors = () => [...document.querySelectorAll(".track-select:checked")].map(item => item.value);

    async function startTracking(batch, submit) {
      submit.disabled = true;
      feedback.hidden = true;
      try {
        const result = await api("/api/library/jobs", {method:"POST", headers:{"Content-Type":"application/json"},
          body:JSON.stringify({
            ...batch, kind:"tracking", page:Number(trackingRun.dataset.page),
            filters:Object.fromEntries(new URLSearchParams(location.search)),
            preview:document.getElementById("track-preview").checked
          })});
        if (result.url) {
          location.assign(result.url);
          return;
        }
        feedback.textContent = result.message;
        feedback.hidden = false;
      } catch (error) {
        if (dialog.open) {
          feedback.textContent = error.message;
          feedback.hidden = false;
        } else message(error.message, true);
      } finally {
        submit.disabled = false;
      }
    }

    trackingRun.addEventListener("click", () => {
      const selected = selectedAuthors();
      if (selected.length) startTracking({selected}, trackingRun);
      else {
        form.reset();
        feedback.hidden = true;
        dialog.showModal();
      }
    });
    document.getElementById("tracking-cancel").addEventListener("click", () => dialog.close());
    form.addEventListener("submit", event => {
      event.preventDefault();
      startTracking(parseForm(form), event.submitter || form.querySelector(".primary"));
    });
    document.querySelectorAll(".track-select").forEach(checkbox => checkbox.addEventListener("change", () => {
      const count = selectedAuthors().length;
      trackingRun.textContent = count ? `检查勾选的 ${count} 位` : "设置追更批次";
    }));
  }

  document.addEventListener("change", event => {
    const select = event.target;
    if (select.matches('select[name="mode"]')) {
      const form = select.closest("form");
      form.querySelectorAll("[data-mode]").forEach(label => label.hidden = label.dataset.mode !== select.value);
      form.elements.days.disabled = select.value !== "recent";
    }

  });

  const taskLog = document.getElementById("task-log");
  if (taskLog) {
    const liveStatus = document.getElementById("task-live-status");
    const authors = document.getElementById("task-authors");
    let authorMarkup = authors.innerHTML;
    let active = true;
    window.addEventListener("beforeunload", () => active = false);
    async function poll() {
      if (!active) return;
      try {
        const data = await api("/api/library/status");
        if (data.task_id === Number(taskLog.dataset.task)) {
          const accountConfirm = document.getElementById("confirm-random-account");
          if (accountConfirm) accountConfirm.hidden = !data.waiting_random_account;
          if (liveStatus.textContent !== data.message) liveStatus.textContent = data.message;
          if (taskLog.textContent !== data.log) {
            const atBottom = taskLog.scrollHeight - taskLog.scrollTop - taskLog.clientHeight < 12;
            taskLog.textContent = data.log;
            if (atBottom) taskLog.scrollTop = taskLog.scrollHeight;
          }
          if (!data.running) { setTimeout(() => location.reload(), 1000); return; }
          const response = await fetch(authors.dataset.source, {cache: "no-store"});
          if (!response.ok) throw new Error(response.statusText);
          const markup = await response.text();
          if (markup !== authorMarkup) {
            authors.innerHTML = authorMarkup = markup;
          }
        } else {
          location.reload();
          return;
        }
      } catch {
        liveStatus.textContent = "进度连接中断，正在重试…";
      }
      setTimeout(poll, 900);
    }
    poll();
  }
})();
