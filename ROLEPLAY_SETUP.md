# Roleplay bot

Separate Telegram bot service for the `roleplay-bot` Railway service. It does not modify the existing Neurokhram service.

## Railway variables (roleplay-bot service only)

- `BOT_TOKEN`: token of the new bot from BotFather (do not commit it to Git).
- `ADMIN_ID`: owner Telegram numeric ID. In Railway this service references `ADMIN_ID` from `glorious-success`.
- `OPENROUTER_API_KEY`: references the existing `OPENROUTER_API_KEY` from `glorious-success`.
- `OPENROUTER_MODEL`: defaults to `openrouter/auto`.
- `DB_PATH`: `/data/roleplay.sqlite3`.

Mount a Railway Volume at `/data`.

## Commands

Build: `pip install -r requirements.txt -r requirements-roleplay.txt`

Start: `python roleplay_bot.py`

## Owner panel

Send `/admin` from the Telegram account whose numeric ID is configured in `ADMIN_ID`.

The owner panel provides statistics, recent users, character and world setup, response style and model settings, user blocking, per-user history reset, and broadcasts.

Users can send `/reset` to clear only their own history.
