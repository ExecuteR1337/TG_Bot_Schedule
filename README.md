# TG_Bot_Schedule

Telegram bot for the schedule and homework of two RTU student groups, spring semester 2024/25. It was written for those groups only, so the group numbers, subjects, lecture names and timezone are hardcoded.

By [ExecuteR1337](https://github.com/ExecuteR1337) and [AmirIst](https://github.com/AmirIst). No longer maintained.

## What it does

- Imports each group's schedule from the `.ics` file exported from ORTUS and shows the next 7 days. Latvian lecture titles are replaced with short English names (`LECTURES` in `bot.py`).
- On weekdays (Europe/Riga time), sends every subscribed user the day's lessons at 08:00 and pending homework at 20:00.
- Keeps a homework list per group. Admins edit it from the chat menu. Deadlines due today or tomorrow are listed first, and expired ones are cleared automatically.
- The interface is themed around 2B from NieR: Automata. `/pleasure` sends a random picture.

| Command | |
|---|---|
| `/start`, `/menu` | main menu |
| `/change_group` | choose group 1 or 2 |
| `/turnon_notifications`, `/turnoff_notifications` | daily messages on or off |
| `/update_database` | upload a new `.ics` schedule |
| `/pleasure` | random picture |

Sending the `admin_code` from `api.json` as a message gives the sender admin rights. Admins can see the homework editing menu.

## Running

```
pip install -r requirements.txt
python bot.py
```

`api.json` must be next to `bot.py`:

```json
{
  "api": "telegram bot token",
  "admin_code": "any string"
}
```

On first start the bot creates `db.db` and imports both schedules from `ics_source/`. A schedule uploaded through `/update_database` must keep its original file name (`1Studenta_grafiks_24_25-P.ics` or `2Studenta_grafiks_24_25-P.ics`), because the first character is used as the group number.

## Layout

- `bot.py` holds all the code. `Main` covers commands, menus, the schedule, homework and the `.ics` import. `Notif` runs the two daily jobs with APScheduler. Both run in separate threads and share one SQLite connection.
- `assets/` holds the images used in the menus and notifications.
- `ics_source/` holds the original schedule exports.
- `logs/bot.log` is created at runtime.
