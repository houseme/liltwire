"use strict";

const language = document.querySelector(".language");
const locale = language.querySelector(".locale");
const languages = document.getElementById("languages");
const navToggle = document.querySelector(".nav-toggle");
const nav = document.getElementById("navigation");

// The English HTML is also the fallback when storage or JavaScript is unavailable.
const translations = [...document.querySelectorAll("[data-zh], [data-zh-label]")].map(element => {
  const attribute = element.hasAttribute("data-zh-label") ? "aria-label" :
    element.tagName === "META" ? "content" : null;
  const en = attribute ? element.getAttribute(attribute) : element.textContent;
  const zh = element.dataset.zhLabel || element.dataset.zh;
  return { element, attribute, en, zh };
});

const guides = [...document.querySelectorAll('a[href*="/docs/en/"], a[href*="/main/"][href*="README.md"]')].map(link => {
  const en = link.href;
  const zh = new URL(en.includes("/docs/en/") ? en.replace("/docs/en/", "/docs/zh/") :
    en.replace("README.md", "README.zh-CN.md"));
  if (link.dataset.zhHash) zh.hash = link.dataset.zhHash;
  return { link, en, zh: zh.href };
});

function setLanguage(lang) {
  const chinese = lang === "zh-CN";
  document.documentElement.lang = lang;
  for (const { element, attribute, en, zh } of translations) {
    const value = chinese ? zh : en;
    if (attribute) element.setAttribute(attribute, value);
    else element.textContent = value;
  }
  for (const { link, en, zh } of guides) link.href = chinese ? zh : en;
  for (const option of languages.children) {
    option.setAttribute("aria-pressed", String(option.lang === lang));
  }
}

try {
  if (localStorage.getItem("liltwire-language") === "zh-CN") setLanguage("zh-CN");
} catch { /* Local files may have storage disabled. */ }

function showLanguages(open) {
  languages.hidden = !open;
  locale.setAttribute("aria-expanded", String(open));
}

function showNavigation(open) {
  nav.classList.toggle("open", open);
  navToggle.setAttribute("aria-expanded", String(open));
}

language.hidden = false;
navToggle.hidden = false;
locale.addEventListener("click", () => showLanguages(languages.hidden));
navToggle.addEventListener("click", () => {
  const open = !nav.classList.contains("open");
  showNavigation(open);
  if (open) nav.firstElementChild.focus({ preventScroll: true });
});
for (const option of languages.children) {
  option.addEventListener("click", () => {
    setLanguage(option.lang);
    clearFeedback();
    showLanguages(false);
    locale.focus();
    try {
      localStorage.setItem("liltwire-language", option.lang);
    } catch { /* Keep the selection for this page. */ }
  });
}

document.addEventListener("click", event => {
  if (!language.contains(event.target)) showLanguages(false);
  if (!navToggle.contains(event.target)) showNavigation(false);
});
document.addEventListener("focusin", event => {
  if (!language.contains(event.target)) showLanguages(false);
  if (!nav.contains(event.target) && !navToggle.contains(event.target)) showNavigation(false);
});
document.addEventListener("keydown", event => {
  if (event.key !== "Escape") return;
  if (!languages.hidden) {
    showLanguages(false);
    locale.focus();
  } else if (nav.classList.contains("open")) {
    showNavigation(false);
    navToggle.focus();
  }
});

const copy = document.querySelector(".copy");
const notice = document.querySelector(".notice");
let feedbackTimer;

function clearFeedback() {
  clearTimeout(feedbackTimer);
  notice.textContent = "";
  copy.classList.remove("copied");
}

for (const group of document.querySelectorAll("[data-switcher] .switch")) {
  function select(active) {
    for (const button of group.children) {
      const selected = button === active;
      button.setAttribute("aria-pressed", String(selected));
      document.getElementById(button.getAttribute("aria-controls")).hidden = !selected;
    }
    clearFeedback();
  }
  for (const button of group.children) button.addEventListener("click", () => select(button));
  select(group.firstElementChild);
  group.hidden = false;
}

copy.hidden = false;
copy.addEventListener("click", async () => {
  const code = document.querySelector(".terminal > div:not([hidden]) pre code");
  clearFeedback();
  try {
    await navigator.clipboard.writeText(code.textContent);
    copy.classList.add("copied");
    notice.textContent = document.documentElement.lang === "en" ? "Copied" : "已复制";
  } catch {
    const selection = window.getSelection();
    selection.selectAllChildren(code);
    notice.textContent = document.documentElement.lang === "en" ?
      "Selected. Press Ctrl+C or ⌘C to copy." : "已选中，请按 Ctrl+C 或 ⌘C 复制。";
  }
  feedbackTimer = setTimeout(clearFeedback, 2600);
});
