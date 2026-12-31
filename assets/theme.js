(function () {
  var key = "ecard-theme";
  var btn = document.getElementById("themeToggle");
  if (!btn) return;
  btn.hidden = false;
  var modeLabel = document.createElement("span");
  modeLabel.className = "ecard-mode-label";
  modeLabel.setAttribute("aria-hidden", "true");
  btn.appendChild(modeLabel);

  function currentTheme() {
    return document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
  }

  function applyTheme(theme, persist) {
    document.documentElement.setAttribute("data-theme", theme);
    var meta = document.querySelector('meta[name="theme-color"]');
    if (meta) meta.setAttribute("content", theme === "dark" ? "#000000" : "#F5F5F7");
    btn.setAttribute("aria-label", theme === "dark" ? "切換淺色模式" : "切換深色模式");
    btn.setAttribute("title", theme === "dark" ? "切換淺色" : "切換深色");
    modeLabel.textContent = theme === "dark" ? "淺色" : "深色";
    if (persist) {
      try { localStorage.setItem(key, theme); } catch (e) {}
    }
    try {
      document.documentElement.dispatchEvent(new CustomEvent("ecard-theme-change", { detail: { theme: theme } }));
    } catch (e) {}
  }

  window.ecardThemeColors = function () {
    var s = getComputedStyle(document.documentElement);
    function v(name, fallback) {
      var val = s.getPropertyValue(name).trim();
      return val || fallback || "";
    }
    return {
      accent: v("--color-accent", "#0F2042"),
      ink: v("--color-ink", "#0F2042"),
      secondary: v("--color-secondary", "#6E6E73"),
      tertiary: v("--color-tertiary", "#8E8E93"),
      surface: v("--color-surface", "#FFFFFF"),
      bg: v("--color-bg", "#F5F5F7"),
      onAccent: v("--color-on-accent", "#FFFFFF"),
      separator: v("--color-separator", "rgba(60, 60, 67, 0.12)"),
      chartLine: v("--color-chart-line", "#2563EB"),
      chartLineFill: v("--color-chart-line-fill", "rgba(37, 99, 235, 0.08)"),
      chartBar: v("--color-chart-bar", "rgba(203, 213, 225, 0.75)"),
      chartBarHover: v("--color-chart-bar-hover", "rgba(148, 163, 184, 0.9)"),
      chartGrid: v("--color-chart-grid", "#F1F5F9"),
      chartTick: v("--color-chart-tick", "#64748B"),
      tooltip: v("--color-tooltip-bg", "rgba(15, 23, 42, 0.92)"),
      male: v("--color-male", "#3B6AE0"),
      female: v("--color-female", "#E11D48"),
      femaleHot: v("--color-female-hot", "#C9344C")
    };
  }

  applyTheme(currentTheme(), false);

  btn.addEventListener("click", function () {
    var next = currentTheme() === "dark" ? "light" : "dark";
    applyTheme(next, true);
    var ev = next === "dark" ? "點擊-切換深色" : "點擊-切換淺色";
    if (window.goatcounter && typeof window.goatcounter.count === "function") {
      window.goatcounter.count({ path: ev, title: ev, event: true });
    }
  });

  try {
    if (!localStorage.getItem(key) && window.matchMedia) {
      var mq = window.matchMedia("(prefers-color-scheme: dark)");
      var onChange = function (e) {
        if (!localStorage.getItem(key)) applyTheme(e.matches ? "dark" : "light", false);
      };
      if (typeof mq.addEventListener === "function") mq.addEventListener("change", onChange);
      else if (typeof mq.addListener === "function") mq.addListener(onChange);
    }
  } catch (e) {}
})();
