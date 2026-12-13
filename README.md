# hermes-telegram-always-rich

**Язык / Language:** [Русский](#hermes-telegram-always-rich) · [English](#english)

User-плагин для [Hermes Agent](https://github.com/NousResearch/hermes-agent): все финальные ответы в Telegram уходят через нативный rich-эндпоинт, а не только «спецслучаи».

## Зачем

Встроенный адаптер Hermes при включённом `rich_messages: true` использует Bot API 10.1 (`sendRichMessage`) только для сообщений, где MarkdownV2 реально деградирует: pipe-таблицы, task lists, `<details>`, блочная математика. Обычная проза уходит по старому MarkdownV2 — и выглядит плоской (экранированные символы, таблицы схлопываются в буллеты). Клиент Telegram нативно рендерит rich-сообщения целиком. Плагин убирает этот gate: **любое** непустое сообщение отправляется как rich.

## Что делает

- 📬 Все финальные ответы → `sendRichMessage` (нативный рендер: таблицы-сетки, чекбоксы, отступы, списки)
- 🛡️ Штатные guard'ы сохраняются: CJK-артефакты (кроме случая `allow_cjk_rich_messages`), crash-shape `<details>`+математика на Desktop (tdesktop#30808), лимит 32K
- ✏️ Сообщения, которые будут редактироваться (стриминг-превью, статус-пузыри), остаются на MarkdownV2
- ♻️ Постоянный latch «rich отключён после одной ошибки» (у bundled-адаптера) заменён на TTL 5 минут — одна случайная capability-ошибка больше не убивает rich на всё время жизни адаптера
- Переживает перезапуск гейтвея, hot-reload и `reconcile-platforms` — патчатся все копии классов адаптера и consumer'а, плюс ленивый self-healing при первой отправке

## Как работает

Duck-type патч: `register()` находит `TelegramAdapter` и `GatewayStreamConsumer` в `sys.modules` (префиксы `plugins.`, `hermes_plugins.`, `gateway.`, дедуп по identity), подменяет `_needs_rich_rendering` на «True для любого непустого текста» и вешает version-guarded обёртки (повторный enable не оборачивает метод дважды). Если модули ещё не загружены — retry до ~120 с через event loop или daemon-thread (boot без loop). Marker-файл `tg-always-rich-loaded.txt` перечисляет пропатченные классы — состояние проверяемо.

## Установка

1. Скопировать репозиторий в каталог плагинов Hermes, например `/opt/data/plugins/telegram-always-rich/`
2. `hermes plugins enable telegram-always-rich` (или перезапуск гейтвея)
3. Проверить: в `gateway.log` строки «patched …», marker-файл содержит список классов

Откат: `hermes plugins disable telegram-always-rich`.

## Конфигурация

Не требуется. Нужны штатные `platforms.telegram.extra.rich_messages = true` (и опционально `allow_cjk_rich_messages`, `rich_drafts`).

## Версия

v1.1.1 — см. подробную историю версий (v2 TTL-latch, v3 instrumentация, v4 root-cause fix двух копий классов, v5 boot-гонка) в docstring `__init__.py`.

---

# English

User plugin for [Hermes Agent](https://github.com/NousResearch/hermes-agent): every final Telegram reply goes through the native rich endpoint, not just "special cases".

## Why

With `rich_messages: true`, the bundled Hermes adapter uses Bot API 10.1 (`sendRichMessage`) only for messages where MarkdownV2 genuinely degrades: pipe tables, task lists, `<details>` blocks, block math. Ordinary prose stays on legacy MarkdownV2 and renders flat (escaped characters, tables collapsed into bullets) — even though the Telegram client natively renders full rich messages. The plugin removes that gate: **any** non-blank message is sent as rich.

## What it does

- 📬 All final replies → `sendRichMessage` (native rendering: real table grids, checkboxes, indentation, lists)
- 🛡️ Bundled safety guards preserved: CJK garble shape (unless `allow_cjk_rich_messages`), Desktop crash shape of `<details>`+math (tdesktop#30808), 32K size cap
- ✏️ Messages expected to be edited (streaming previews, progress bubbles) stay on MarkdownV2
- ♻️ The bundled adapter's PERMANENT "rich disabled after one capability error" latch becomes a 5-minute TTL — one transient error no longer kills rich for the adapter's whole lifetime
- Survives gateway restarts, hot-reloads and `reconcile-platforms`: every copy of the adapter/consumer classes gets patched, plus a lazy self-heal on the first send

## How it works

Duck-type patching: `register()` locates `TelegramAdapter` and `GatewayStreamConsumer` in `sys.modules` (prefixes `plugins.`, `hermes_plugins.`, `gateway.`, deduped by identity), replaces `_needs_rich_rendering` with "True for any non-blank text" and installs version-guarded wrappers (re-enable never double-wraps). If the modules are not loaded yet, it retries for up to ~120 s via the event loop or a daemon thread (boot without loop). The `tg-always-rich-loaded.txt` marker lists every patched class — the applied state is verifiable.

## Install

1. Copy this repo into the Hermes plugins directory, e.g. `/opt/data/plugins/telegram-always-rich/`
2. `hermes plugins enable telegram-always-rich` (or restart the gateway)
3. Verify: "patched …" lines in `gateway.log`, marker file lists the classes

Rollback: `hermes plugins disable telegram-always-rich`.

## Configuration

None required. Needs stock `platforms.telegram.extra.rich_messages = true` (optionally `allow_cjk_rich_messages`, `rich_drafts`).

## Version

v1.1.1 — see the detailed version history (v2 TTL latch, v3 instrumentation, v4 root-cause fix for the two class copies, v5 boot race) in the `__init__.py` docstring.
