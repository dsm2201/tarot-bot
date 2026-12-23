from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import Mock, AsyncMock, patch

import bot
import funnel as f
from storage import MSK, State


class SeriesTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.state = State()
        self.state.put = self.state.data.__setitem__
        self.state.requests = Mock()
        self.state.requests.get_all_values.return_value = [["created", "user_id", "username", "pack", "question", "status"]]
        self.rules = Mock()
        self.rules.get_all_values.return_value = [f.FIELDS, *f.DEFAULT]
        self.journal = Mock()
        self.rows = [f.EVENTS]
        self.journal.get_all_values.return_value = self.rows
        self.journal.append_row.side_effect = lambda row, **kw: self.rows.append(row)
        self.tabs = self.rules, self.journal
        self.actions = Mock()
        self.actions.get_all_records.return_value = []
        self.ctx = SimpleNamespace(bot=AsyncMock(), user_data={})
        self.query = AsyncMock()
        self.query.from_user.id = 42
        self.update = SimpleNamespace(callback_query=self.query, effective_chat=SimpleNamespace(type="private"))
        self.send = AsyncMock(return_value=True)
        self.enterContext(patch.multiple(bot, STATE=self.state, SERIES=self.tabs))
        f.initialize(self.state, self.tabs)

    async def run_day(self, day):
        self.state.data["series:42"] = (datetime.now(MSK) - timedelta(days=day)).isoformat(timespec="seconds")
        return await f.run(self.ctx, self.state, self.tabs, self.actions, "@channel", "https://t.me/channel", self.send)

    async def click(self, data):
        self.query.data = data
        await bot.button(self.update, self.ctx)

    def test_recipient_filter(self):
        users = [{"user_id": x} for x in ("1", "1", "2", "3", "4", "5", "6", "0", "-1", "")]
        self.state.data.update({"mail:2": "off", "mail:3": "on", "series:4": "stopped"})
        self.assertEqual(f.invite_ids(users, self.state, {"5": "paid"}, [["", "6", "0", "invite_sent"]]), ["1"])

    async def test_declined(self):
        self.assertFalse(bot.receives(42))
        await self.click("consent:no")
        self.assertFalse(bot.receives(42))
        await self.click("consent:yes")
        self.assertFalse(bot.receives(42))

    async def test_consent(self):
        await self.click("consent:yes")
        self.assertTrue(bot.receives(42))
        self.assertTrue(f.active(self.state, "42", datetime.now(MSK)))
        await self.click("series:stop")
        self.assertFalse(f.active(self.state, "42", datetime.now(MSK)))

    async def test_duplicates(self):
        await self.run_day(3)
        await self.run_day(3)
        self.send.assert_awaited_once()
        self.assertEqual([r[-1] for r in self.rows[1:]], ["reserved", "sent"])

    async def test_exclude_applicant(self):
        self.state.requests.get_all_values.return_value.append(["", "42", "", "", "", "paid"])
        await self.run_day(7)
        self.send.assert_not_awaited()

    async def test_outside(self):
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
        await self.run_day(1)
        self.send.assert_not_awaited()
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="left")
        await self.run_day(1)
        self.send.assert_awaited_once()

    async def test_interest(self):
        await self.run_day(5)
        self.send.assert_not_awaited()
        self.actions.get_all_records.return_value = [{"user_id": "42", "ts_iso": f.stamp(), "action": "pack_view"}]
        await self.run_day(5)
        self.send.assert_awaited_once()

    async def test_quiet(self):
        self.actions.get_all_records.return_value = [{"user_id": "42", "ts_iso": f.stamp(), "action": "dice"}]
        await self.run_day(14)
        self.send.assert_not_awaited()
        self.actions.get_all_records.return_value = []
        await self.run_day(14)
        self.send.assert_awaited_once()

    async def test_preview_pause(self):
        await f.admin(self.query, self.state, self.tabs, ["st", "series"])
        await f.admin(self.query, self.state, self.tabs, ["st", "series_preview", "3"])
        await f.admin(self.query, self.state, self.tabs, ["st", "series_pause"])
        self.assertEqual(await self.run_day(3), "paused")
        self.send.assert_not_awaited()

    async def test_change_needs_approval(self):
        self.rules.get_all_values.return_value = [f.FIELDS, f.DEFAULT[1]]
        self.assertEqual(await self.run_day(3), "paused")
        self.send.assert_not_awaited()

    def test_invalid_steps(self):
        with self.assertRaises(ValueError):
            f.parse([f.FIELDS, *f.DEFAULT, f.DEFAULT[0]])

