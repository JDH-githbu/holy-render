# Holy Render Agent Kit

**Zero-config collaborative LAN rendering for Blender, FFmpeg & any CLI renderer.**

## Quick Start (RU)

1. Распакуйте этот `.zip` в любую удобную папку (например, `C:\Tools\holy-render`).
2. **Вариант А (для ИИ-агента):** Просто укажите вашему ИИ-агенту на эту папку и напишите:
   > «Используй holy-render из этой папки для совместного рендера по локальной сети».
   Агент сам прочитает `AGENT.md` / `SKILL.md`, проверит связь и начнёт рендерить на обоих ПК вместе.
3. **Вариант Б (интерактивная установка в MCP вашей IDE):**
   Запустите двойным кликом **`Setup-AI-Agent.bat`** — выберите вашу IDE / ИИ-агент (Antigravity, Claude Desktop, Claude Code, Cursor, Windsurf, VS Code, Cline, Roo Code, Codex, Gemini CLI) для автоматической установки или чистого удаления MCP-сервера.
4. **Проверка связи:** Запустите `Check-Connection.bat` или выполните:
   ```powershell
   holy-render.exe connect --verify
   ```
5. **Пример ручного запуска рендера:**
   ```powershell
   holy-render.exe --connect --start render --path "scene.blend" --frames 1-120 --out ".\renders"
   ```

## Quick Start (EN)

1. Extract this `.zip` anywhere (e.g., `C:\Tools\holy-render`).
2. Point your AI agent to this folder (it reads `AGENT.md` / `SKILL.md`), OR double-click **`Setup-AI-Agent.bat`** to interactively install/uninstall Holy Render MCP into your IDE / AI agent.
3. Run `Check-Connection.bat` to verify instant LAN connection to the paired host PC(s).
4. Render anything collaboratively:
   ```powershell
   holy-render.exe render --path "scene.blend" --frames 1-120 --out ".\renders"
   ```

> **Security:** Keep `holy-render.cluster.json` private to your trusted LAN — it contains your pre-shared cluster encryption token.
