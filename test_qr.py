"""Cross-flow tests with string-valued Sheets cells and a fake Telegram transport."""
import asyncio
import unittest
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import bot
import funnel
from storage import MSK, State

yield_control = asyncio.sleep
HEADER = "user_id card_key segment day_num sent_at status error_msg subscribed_after".split()


class QrTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.now = datetime(2027, 1, 1, 7, 6, tzinfo=MSK)
        self.ctx = SimpleNamespace(bot=AsyncMock(), bot_data={})
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="left")
        self.state = State()
        self.state.put = self.state.data.__setitem__
        self.state.data["mail:42"] = "on"
        self.state.requests = Mock()
        self.state.requests.get_all_values.return_value = [
            ["created", "user_id", "username", "pack", "question", "status"]]
        self.rules = Mock()
        self.rules.get_all_values.return_value = [funnel.FIELDS, *funnel.DEFAULT]
        self.events = self.table(funnel.EVENTS)
        self.history = self.table(HEADER)
        self.actions = Mock()
        self.actions.get_all_records.return_value = []
        self.visits = []
        self.enterContext(patch.multiple(
            bot, STATE=self.state, SERIES=(self.rules, self.events),
            GS_USERS_WS=None, GS_NURTURE_WS=self.history, GS_ACTIONS_WS=self.actions,
            CHANNEL_USERNAME="@example", CHANNEL_LINK="https://t.me/example",
            load_users=lambda: self.visits))
        self.enterContext(patch.object(bot.asyncio, "sleep", AsyncMock()))
        self.clock = self.enterContext(patch.object(bot, "datetime", wraps=datetime))
        self.enterContext(patch.object(funnel, "datetime", self.clock))
        self.clock.now.side_effect = lambda zone: self.now.astimezone(zone)
        self.clock.fromisoformat.side_effect = datetime.fromisoformat
        self.state.data["series_version"] = funnel.revision(funnel.parse(self.rules.get_all_values()))

    @staticmethod
    def table(header):
        sheet = Mock()
        rows = [header]
        sheet.get_all_values.return_value = rows
        sheet.append_row.side_effect = lambda row, **kw: rows.append(list(map(str, row)))
        return sheet

    def visit(self, days, card="Magician", uid="42"):
        when = self.now - timedelta(days=days)
        self.visits.append(dict(user_id=uid, date_iso=when.astimezone(bot.UTC).isoformat(), card_key=card))

    def enrolled(self, age):
        self.state.data["series:42"] = (self.now - timedelta(days=age)).isoformat()

    @property
    def texts(self):
        return [c.kwargs["text"] for c in self.ctx.bot.send_message.await_args_list]

    async def test_completed_series_and_new_cycle(self):
        self.enrolled(30)
        self.visit(360)
        self.visit(1, "Star")
        self.visit(0, "")
        self.history.get_all_values.return_value.append(
            ["42", "Magician", "unsub", "1", (self.now - timedelta(days=359)).isoformat(), "ok", "", ""])
        await bot.nurture_job(self.ctx)
        self.ctx.bot_data.clear()
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [bot.NURTURE_UNSUB["Star"]["day_1"].format(channel="@example")])

    async def test_old_visits_do_not_restart_without_new_qr(self):
        self.enrolled(30)
        self.visit(360)
        self.visit(1, "")
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [])

    async def test_moscow_midnight(self):
        self.visit(1)
        self.visits[0]["date_iso"] = "2026-12-31T21:15:00+00:00"
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [])
        self.now += timedelta(days=1)
        await bot.nurture_job(self.ctx)
        self.assertEqual(len(self.texts), 1)

    async def test_no_qr_to_stopped_unsubscribed_or_applicant(self):
        for uid in ("41", "42", "43", "44"):
            self.visit(1, uid=uid)
        self.state.data.update({"mail:41": "off", "series:42": "stopped",
                                "lead:43": "new", "mail:43": "on"})
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [])

    async def test_qr_visit_order_and_same_step(self):
        self.visit(1, "Star")
        self.visit(3)
        self.visit(3)
        self.visit(0, "")
        await bot.nurture_job(self.ctx)
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [bot.NURTURE_UNSUB["Star"]["day_3"].format(channel="@example")])

    async def morning(self):
        await bot.daily_reminder_job(self.ctx)
        await bot.series_job(self.ctx)
        await bot.nurture_job(self.ctx)

    async def test_same_day_prioritizes_qr_over_series(self):
        self.enrolled(3)
        self.visit(3)
        await self.morning()
        self.assertEqual(self.texts, [bot.NURTURE_UNSUB["Magician"]["day_3"].format(channel="@example")])
        self.assertEqual(self.events.get_all_values.return_value, [funnel.EVENTS])
        self.assertEqual(self.history.append_row.call_count, 1)
        self.assertEqual(self.ctx.bot.get_chat_member.await_count, 1)
        await self.morning()
        self.assertEqual(len(self.texts), 1)

    async def test_non_overlapping_series_step_still_delivers(self):
        self.enrolled(3)
        self.visit(2)
        await self.morning()
        self.assertEqual(self.texts, [funnel.DEFAULT[1][2]])
        self.history.append_row.assert_not_called()
        self.now += timedelta(days=1)
        await self.morning()
        self.assertEqual(self.texts[-1], bot.NURTURE_UNSUB["Magician"]["day_3"].format(channel="@example"))
        self.assertEqual(len(self.texts), 2)

    async def test_channel_member_wrong_qr_day_keeps_series(self):
        self.enrolled(3)
        self.visit(1)
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
        await self.morning()
        self.assertEqual(self.texts, [funnel.DEFAULT[1][2]])
        self.history.append_row.assert_not_called()

    async def test_day14_for_member_then_daily(self):
        self.enrolled(14)
        self.visit(14)
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
        await self.morning()
        self.assertEqual(self.texts, [bot.NURTURE_SUB["Magician"]["day_14"].format(channel="@example")])
        self.now += timedelta(days=1)
        await self.morning()
        self.assertEqual(len(self.texts), 2)
        self.assertIn("Доброе утро", self.texts[-1])

    async def test_after_series_qr_replaces_daily(self):
        self.enrolled(17)
        self.visit(1)
        await self.morning()
        self.assertEqual(self.texts, [bot.NURTURE_UNSUB["Magician"]["day_1"].format(channel="@example")])
        self.now += timedelta(days=1)
        await self.morning()
        self.assertEqual(len(self.texts), 2)
        self.assertIn("Доброе утро", self.texts[1])

    async def test_series_only_permission_is_not_general_mail(self):
        self.state.data.pop("mail:42")
        self.enrolled(3)
        self.visit(3)
        await self.morning()
        self.assertEqual(self.texts, [funnel.DEFAULT[1][2]])
        self.history.append_row.assert_not_called()

    async def test_qr_failure_does_not_change_other_recipients(self):
        self.enrolled(3)
        self.visit(3)
        self.visit(1, "", uid="43")
        self.state.data["mail:43"] = "on"
        self.ctx.bot.get_chat_member.side_effect = TimeoutError()
        await self.morning()
        self.assertEqual(len(self.texts), 2)
        self.assertIn("Доброе утро", self.texts[0])
        self.assertEqual(self.texts[1], funnel.DEFAULT[1][2])
        self.history.append_row.assert_not_called()

    async def test_unsubscribe_while_waiting_for_telegram(self):
        self.visit(3)
        def unsubscribe(**kwargs):
            self.state.data["mail:42"] = "off"
            return SimpleNamespace(status="member")
        self.ctx.bot.get_chat_member.side_effect = unsubscribe
        await bot.nurture_job(self.ctx)
        self.assertEqual(self.texts, [])
        self.history.append_row.assert_not_called()

    async def test_prior_delivery_before_month_boundary(self):
        self.visit(3)
        self.history.get_all_values.return_value.append(
            ["42", "Magician", "unsub", "3", "2026-12-31T21:15:00+00:00", "ok", "", ""])
        await self.morning()
        self.assertEqual(self.texts, [])

    async def test_generic_morning_cannot_turn_into_second_qr_after_restart(self):
        self.visit(1)
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
        await bot.daily_reminder_job(self.ctx)
        self.assertEqual(len(self.texts), 1)
        fresh = State()
        fresh.data.update(self.state.data)
        fresh.put = fresh.data.__setitem__
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="left")
        with patch.object(bot, "STATE", fresh):
            await bot.nurture_job(self.ctx)
        self.assertEqual(len(self.texts), 1)


    async def test_parallel_recovery_uses_one_membership_snapshot(self):
        self.visit(1)
        statuses = iter(("member", "left"))

        async def change_membership(**kwargs):
            status = next(statuses)
            await yield_control(0.03)
            return SimpleNamespace(status=status)

        self.ctx.bot.get_chat_member.side_effect = change_membership
        await asyncio.gather(bot.daily_reminder_job(self.ctx), bot.nurture_job(self.ctx))
        self.assertEqual(len(self.texts), 1)
        self.assertEqual(self.ctx.bot.get_chat_member.await_count, 1)

    async def test_segment_write_failure_is_isolated(self):
        self.visit(1)
        self.visit(0, "", uid="43")
        self.state.data["mail:43"] = "on"
        self.state.put = Mock(side_effect=OSError())
        await self.morning()
        self.assertEqual(len(self.texts), 1)
        self.assertEqual(self.ctx.bot.send_message.await_args.kwargs["chat_id"], 43)
