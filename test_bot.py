import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import bot


class BotTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.sheet = Mock()
        self.rows = [["job", "date_msk", "started", "status"]]
        state = bot.State()
        state.settings = Mock()
        state.settings.get_all_values.return_value = [["card_mode", "auto"]]
        state.jobs = Mock()
        state.jobs.get_all_values.return_value = self.rows

        def append(row, **kwargs):
            # gspread get_all_values() returns formatted strings even for numeric cells.
            self.rows.append([str(cell) for cell in row])
            return {"updates": {"updatedRange": f"bot_jobs!A{len(self.rows)}:D{len(self.rows)}"}}

        def update(range_name, values, **kwargs):
            self.rows[int(range_name[1:])-1][3] = values[0][0]

        state.jobs.append_row.side_effect = append
        state.jobs.update.side_effect = update
        state.put = Mock(side_effect=state.data.__setitem__)
        state.request = Mock(return_value=7)
        self.enterContext(patch.object(bot, "STATE", state))
        self.enterContext(patch.object(bot.asyncio, "sleep", AsyncMock()))
        self.enterContext(patch.multiple(bot, GS_SERVICE_JSON=None, GS_SHEET_ID=None, GS_SHEET=None))
        self.user = SimpleNamespace(id=42, username="test", first_name="Test")
        self.msg = AsyncMock()
        self.chat = SimpleNamespace(id=42, type="private", send_photo=AsyncMock(), send_message=AsyncMock())
        self.q = AsyncMock()
        self.q.from_user = self.user
        self.q.message = self.msg
        self.u = SimpleNamespace(update_id=1, effective_chat=self.chat, effective_user=self.user,
                                 message=self.msg, callback_query=self.q, effective_message=self.msg)
        self.ctx = SimpleNamespace(user_data={}, bot_data={}, bot=AsyncMock(), args=[])
        self.enterContext(patch.multiple(
            bot, GS_AUTO_NURTURE_WS=self.sheet, ADMIN_IDS={42}, CHANNEL_LINK="https://t.me/example",
            GS_USERS_WS=None, GS_ACTIONS_WS=None, GS_NURTURE_WS=None, GS_CARD_OF_DAY_WS=None,
            PACKS_DATA={"love": dict(title="Любовь", description="Описание", filename="https://example.org/a.jpg")},
            CARD_OF_DAY_STATUS={"enabled": False}))

    async def click(self, data):
        self.q.data = data
        await bot.button(self.u, self.ctx)

    async def write(self, text):
        self.msg.text = text
        await bot.handle_text(self.u, self.ctx)

    async def test_plain_admin_text(self):
        await self.write("Привет")
        await self.write("15")
        self.sheet.update.assert_not_called()

    async def test_manual_broadcast(self):
        await self.click("st:broadcast_menu")
        await self.write("первая версия")
        old = self.msg.reply_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        await self.write("вторая версия")
        key = self.msg.reply_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        with patch.object(bot, "get_cached_users", return_value=[{"user_id": "10"}] * 2):
            await self.click(old)
            self.ctx.bot.send_message.assert_not_awaited()
            await self.click(key)
            await self.click(key)
        self.ctx.bot.send_message.assert_awaited_once_with(chat_id=10, text="вторая версия")
        self.sheet.update.assert_not_called()

    async def test_auto_editor(self):
        await self.click("st:auto_period")
        await self.write("-1")
        self.sheet.update.assert_not_called()
        await self.write("5")
        self.sheet.update.assert_called_once_with(range_name="I1", values=[[5]], raw=True)
        await self.click("st:auto_text")
        await self.write("12")
        self.sheet.update.assert_called_with(range_name="H1", values=[["12"]], raw=True)
        await self.click("st:auto_text")
        await self.click("st:menu")
        await self.write("случайный текст")
        self.assertEqual(self.sheet.update.call_count, 2)

    async def test_auto_unique(self):
        bot.STATE.put("auto_approval", bot.approval("Текст","7"))
        self.sheet.row_values.return_value = [""] * 7 + ["Текст", "7"]
        self.sheet.get_all_values.return_value = [[], ["11", "", "", "", bot.datetime.now(bot.UTC).date().isoformat()]]
        users = [{"user_id": n} for n in ("10", "10", "11", "", "abc")]
        with patch.object(bot, "get_cached_users", return_value=users):
            await bot.auto_nurture_broadcast(self.ctx)
        self.ctx.bot.send_message.assert_awaited_once_with(chat_id=10, text="Текст")
        self.assertEqual(len(self.sheet.append_rows.call_args.args[0]), 1)

    async def test_attempts(self):
        for command, counter in [("meta_card_today", "meta_used"), ("dice_today_confirm", "dice_used")]:
            self.chat.send_photo.side_effect = bot.TimedOut()
            await self.click(command)
            self.assertEqual(self.ctx.user_data[counter], 0)
            self.chat.send_photo.side_effect = None
            await self.click(command)
            self.assertEqual(self.ctx.user_data[counter], 1)
            await self.click(command)
        self.assertEqual(self.chat.send_photo.await_count, 4)

    async def test_manual_card(self):
        bot.STATE.settings.get_all_values.return_value = [["card_mode", "manual"]]
        card = {"file_name": "0_durak.jpg", "text": "Карта", "card_title": "Шут"}
        with patch.object(bot, "load_card_of_the_day", return_value=card):
            await bot.send_card_of_the_day_to_channel(self.ctx)
            self.ctx.bot.send_photo.assert_not_awaited()
            await self.click("st:test_card")
        self.ctx.bot.send_photo.assert_awaited_once()
        self.assertFalse(bot.CARD_OF_DAY_STATUS["enabled"])

    async def test_pack(self):
        self.msg.reply_photo.side_effect = RuntimeError()
        await self.click("pack:love")
        self.assertIn("Описание", self.msg.reply_text.call_args.args[0])
        with patch.object(bot, "log_action_to_sheet") as log:
            await self.click("pack_select:love")
            log.assert_called_once_with(self.user, "pack_select_love", "bot")
        self.ctx.bot.send_message.assert_not_awaited()
        await self.write("Мой вопрос")
        bot.STATE.request.assert_not_called()
        key = self.ctx.user_data["request"]["key"]
        await self.click("request:send:" + key)
        await self.click("request:send:" + key)
        bot.STATE.request.assert_called_once()
        self.ctx.bot.send_message.assert_awaited_once()
        self.assertIn("Любовь (love)", self.ctx.bot.send_message.call_args.kwargs["text"])

    def test_drive(self):
        url = "https://drive.google.com/file/d/test123/view?usp=sharing"
        self.assertEqual(bot.photo_source("", url), "https://drive.google.com/uc?export=download&id=test123")
        self.assertIsNone(bot.photo_source(bot.PACKS_DIR, "../bot.py"))

    def test_batch(self):
        self.sheet.get_all_values.return_value = [["user_id", "subscribed"], ["1", "sub"], ["2", ""], ["2"]]
        with patch.object(bot, "GS_USERS_WS", self.sheet):
            bot.update_subscription_flags({"1": "sub", "2": "unsub"})
        self.sheet.batch_update.assert_called_once_with(
            [{"range": "B3", "values": [["unsub"]]}, {"range": "B4", "values": [["unsub"]]}], raw=True)

    async def test_reports(self):
        text = "строка\n" * 1500
        await bot.send_report(self.q, text)
        parts = [self.q.edit_message_text.call_args.args[0]] + [c.args[0] for c in self.msg.reply_text.await_args_list]
        self.assertEqual("".join(parts), text)
        self.assertLessEqual(max(map(len, parts)), 4000)

    async def test_admin_only(self):
        self.user.id = 7
        with patch.object(bot, "load_packs_from_sheets") as load:
            await self.click("st:reload_packs")
            load.assert_not_called()

    async def test_all_start_links(self):
        for arg in ["channel", "rasklad", "day_card", *bot.CARD_KEYS]:
            self.msg.reply_text.reset_mock()
            self.ctx.args = [arg]
            await bot.start(self.u, self.ctx)
            self.assertLessEqual(len(self.msg.reply_text.await_args_list[0].args[0]), 4096)
            self.assertIn("reply_markup", self.msg.reply_text.await_args_list[1].kwargs)
            if arg == "rasklad":
                self.assertIn("request", self.ctx.user_data)

    def test_webhook(self):
        with patch.object(bot, "BOT_TOKEN", "test"), patch.object(bot, "Application") as app, \
                patch.object(bot, "init_gs_client"), patch.object(bot, "load_packs_from_sheets"), \
                patch.dict(bot.os.environ, BASE_URL="https://example.org"):
            bot.main()
        webhook = app.builder.return_value.token.return_value.build.return_value.run_webhook
        self.assertTrue(webhook.call_args.kwargs["secret_token"])


    async def test_nurture_after_plain_start(self):
        now = bot.datetime.now(bot.UTC)
        yesterday = (now - bot.timedelta(days=1)).isoformat()
        header = "user_id card_key segment day_num sent_at status error_msg subscribed_after".split()
        rows = [header]
        self.sheet.get_all_values.return_value = rows
        self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="left")
        users = [dict(user_id="10", date_iso=yesterday, card_key="Magician"),
                 dict(user_id="10", date_iso=now.isoformat(), card_key="")]
        with patch.object(bot, "load_users", return_value=users), patch.object(bot, "GS_NURTURE_WS", self.sheet):
            await bot.nurture_job(self.ctx)
            self.sheet.append_row.assert_called_once()
            rows.append(self.sheet.append_row.call_args.args[0])
            await bot.nurture_job(self.ctx)
            self.ctx.bot.send_message.assert_awaited_once()
            self.sheet.batch_update.assert_not_called()
            rows[1][4] = yesterday
            self.ctx.bot.get_chat_member.return_value = SimpleNamespace(status="member")
            await bot.nurture_job(self.ctx)
            self.sheet.batch_update.assert_called_once_with([{"range": "H2", "values": [["yes"]]}], raw=True)

    async def test_nurture_unavailable(self):
        self.sheet.get_all_values.side_effect = RuntimeError()
        with patch.object(bot, "load_users", return_value=[{}]), patch.object(bot, "GS_NURTURE_WS", self.sheet):
            await bot.nurture_job(self.ctx)
        self.ctx.bot.send_message.assert_not_awaited()

    async def test_multiple_visits(self):
        users = [{"user_id": str(i % 41 + 1)} for i in range(1500)]
        bot.STATE.put("auto_approval", bot.approval("Тест","7"))
        self.sheet.row_values.return_value = [""] * 7 + ["Тест", "7"]
        self.sheet.get_all_values.return_value = [[]]
        with patch.object(bot, "get_cached_users", return_value=users):
            await bot.auto_nurture_broadcast(self.ctx)
        self.assertEqual(self.ctx.bot.send_message.await_count, 41)
        self.assertEqual(len(self.sheet.append_rows.call_args.args[0]), 41)

    async def test_daily_assets(self):
        from pathlib import Path
        files = list(Path(bot.CARD_OF_DAY_DIR).glob("*.[jJ][pP][gG]"))
        self.assertTrue(files)
        for file in files:
            self.assertEqual(bot.photo_source(bot.CARD_OF_DAY_DIR, file.name.lower()), file)
            self.assertTrue(file.read_bytes().startswith(b"\xff\xd8"))

    def build_app(self):
        with patch.object(bot, "BOT_TOKEN", "1234:test"), patch.object(bot.Application, "run_webhook", autospec=True) as run, \
                patch.object(bot, "init_gs_client"), patch.object(bot, "load_packs_from_sheets"), \
                patch.dict(bot.os.environ, BASE_URL="https://example.org"):
            bot.main()
        return run.call_args.args[0]

    def test_real_job_configuration(self):
        with patch.object(bot.version_info, "RUNNING_SHA", None):
            app = self.build_app()
        self.assertIn(bot.version_command, [handler.callback for handler in app.handlers[0]])
        jobs = app.job_queue.jobs()
        self.assertEqual(len([j for j in jobs if not j.name.startswith("recover_")]), 7)
        self.assertEqual({j.name for j in jobs if j.callback == bot.card_tick},
                         {"card_of_day", "card_recovery"})

    async def test_render_start_marker_only_for_new_revision(self):
        key = "render_last_started_sha"
        sha = "9" * 40
        with patch.object(bot.version_info, "RUNNING_SHA", sha):
            jobs = self.build_app().job_queue.get_jobs_by_name("render_start")
            self.assertEqual(len(jobs), 1)
            with patch.object(bot.version_info, "lookup", return_value=(sha, "probe result")) as check:
                await jobs[0].callback(self.ctx)
                check.assert_awaited_once_with(probe=True)
            self.assertEqual(bot.STATE.data[key], sha)
            self.assertIn(f"{sha} / probe result", bot.STATE.data["render_version_check"])
            self.assertFalse(self.build_app().job_queue.get_jobs_by_name("render_start"))
            bot.STATE.put.side_effect = TimeoutError()
            await bot.record_render_start(self.ctx)

    async def test_admin_version_no_network_until_requested(self):
        with patch.object(bot.version_info, "RUNNING_SHA", "a" * 40), patch.object(
                bot.version_info, "lookup", return_value=("b" * 40, "")) as lookup:
            await bot.admin_menu(self.u, self.ctx)
            await self.click("st:menu")
            lookup.assert_not_awaited()
            for call in self.msg.reply_text.call_args_list:
                self.assertIn("aaaaaaa", call.args[0])
                buttons = call.kwargs["reply_markup"].inline_keyboard
                self.assertIn("st:version", [b.callback_data for row in buttons for b in row])
            self.ctx.user_data["mail_editor"] = "draft"
            await bot.version_command(self.u, self.ctx)
            self.assertIn("🟠", self.msg.reply_text.call_args.args[0])
            await self.click("st:version")
            self.assertIn("bbbbbbb", self.msg.reply_text.call_args.args[0])
            lookup.return_value = ("a" * 40, "")
            await self.click("st:version:refresh")
            self.assertIn("✅", self.q.edit_message_text.call_args.args[0])
            self.q.edit_message_text.side_effect = bot.BadRequest("Message is not modified")
            await self.click("st:version:refresh")
            self.assertEqual(self.ctx.user_data["mail_editor"], "draft")
            bot.STATE.put.assert_not_called()

    async def test_version_private_admin_only(self):
        with patch.object(bot.version_info, "report") as report:
            for uid, chat_type in [(17, "private"), (42, "group"), (42, "supergroup")]:
                self.user.id, self.chat.type = uid, chat_type
                await bot.version_command(self.u, self.ctx)
                await self.click("st:version")
                await self.click("st:version:refresh")
            report.assert_not_awaited()
            self.msg.reply_text.assert_not_awaited()
            self.q.edit_message_text.assert_not_awaited()

    async def test_auto_not_approved(self):
        self.sheet.row_values.return_value = [""] * 7 + ["Текст", "7"]
        self.assertEqual(await bot.auto_nurture_broadcast(self.ctx), "paused")
        await self.click("st:auto_nurture_menu")
        key = self.q.edit_message_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        await self.click(key)
        self.assertEqual(bot.STATE.data["auto_approval"], bot.approval("Текст", "7"))
        self.sheet.row_values.return_value[7] = "Новый текст"
        self.assertEqual(await bot.auto_nurture_broadcast(self.ctx), "paused")
        await self.click("st:auto_pause")
        self.assertEqual(bot.STATE.data["auto_approval"], "")

    async def test_unsubscribe(self):
        await self.click("unsubscribe")
        await bot.broadcast_message_to_users_html(self.ctx.bot, [{"user_id": "42"}], "Тест")
        self.ctx.bot.send_message.assert_not_awaited()
        self.ctx.user_data.clear()
        await self.click("main_menu")
        self.assertEqual(self.ctx.user_data["mail"], "off")
        await self.click("subscribe")
        await bot.deliver(self.ctx.bot, 42, "Тест")
        self.ctx.bot.send_message.assert_awaited_once()

    async def test_day_limits(self):
        await self.click("meta_card_today")
        self.ctx.user_data.clear()
        await self.click("meta_card_today")
        self.chat.send_photo.assert_awaited_once()
        await self.click("st:reset_attempts")
        await self.click("meta_card_today")
        self.assertEqual(self.chat.send_photo.await_count, 2)

    async def test_cancel_request(self):
        await self.click("pack:other")
        await self.write("Вопрос")
        await self.click("request:cancel:" + self.ctx.user_data["request"]["key"])
        self.ctx.bot.send_message.assert_not_awaited()
        bot.STATE.request.assert_not_called()

    def morning(self, hour=10, minute=35):
        now = bot.datetime(2026, 12, 31, hour, minute, tzinfo=bot.MSK)
        clock = self.enterContext(patch.object(bot, "datetime"))
        clock.now.return_value = now
        self.enterContext(patch("storage.datetime", clock))
        card = {"file_name": "0_durak.jpg", "text": "Карта", "card_title": "Шут"}
        self.enterContext(patch.object(bot, "load_card_of_the_day", return_value=card))
        return clock

    async def test_card_date_roundtrip_after_legacy_duplicate(self):
        self.morning(7, 5)
        self.rows.append(["card_of_day", "31", "2026-12-31T07:05:01+03:00", "duplicate"])
        await bot.card_tick(self.ctx)
        self.assertEqual(self.rows[-1][:2], ["card_of_day", "2026-12-31"])
        self.assertEqual(self.rows[-1][3], "posted")
        self.assertTrue(self.ctx.bot.send_photo.call_args.kwargs["caption"].startswith("31 декабря 🔔 "))
        # A fresh worker has no cached delivery state. It must see the same post.
        self.ctx.bot_data.clear()
        await bot.card_tick(self.ctx)
        await self.click("st:test_card")
        self.ctx.bot.send_photo.assert_awaited_once()
        self.assertEqual(len(self.rows), 3)
        self.assertIn("уже опубликована", self.msg.reply_text.call_args.args[0])

    async def test_card_reservation_in_different_months(self):
        clock = self.morning(7, 5)
        await bot.publish_manual_card(self.msg, self.ctx)
        clock.now.return_value = clock.now.return_value.replace(year=2027, month=1)
        await bot.card_tick(self.ctx)
        self.assertEqual([r[1] for r in self.rows[1:]], ["2026-12-31", "2027-01-31"])
        self.assertEqual(self.ctx.bot.send_photo.await_count, 2)

    def test_incomplete_card_date_cannot_be_reserved(self):
        for day in (31, "31", "2026-02-31"):
            with self.subTest(day=day), self.assertRaises(ValueError):
                bot.STATE.reserve_card(day)
        bot.STATE.jobs.append_row.assert_not_called()

    async def test_card_race_and_manual(self):
        self.morning()
        await bot.asyncio.gather(bot.card_tick(self.ctx), bot.card_tick(self.ctx),
                                 bot.publish_manual_card(self.msg, self.ctx))
        await bot.card_tick(self.ctx)
        self.ctx.bot.send_photo.assert_awaited_once()
        self.assertEqual(self.rows[1][3], "posted")

    async def test_uncertain_timeout_and_one_alert(self):
        self.morning()
        self.ctx.bot.send_photo.side_effect = bot.TimedOut()
        await bot.card_tick(self.ctx)
        await bot.card_tick(self.ctx)
        await bot.publish_manual_card(self.msg, self.ctx)
        self.ctx.bot.send_photo.assert_awaited_once()
        self.ctx.bot.send_message.assert_awaited_once()
        self.assertEqual(self.rows[1][3], "uncertain")

    async def test_recover_sheet_and_explicit_rejection(self):
        self.morning(7, 5)
        bot.STATE.settings.get_all_values.side_effect = [OSError(), [], [], [], []]
        self.ctx.bot.send_photo.side_effect = [bot.BadRequest("bad image"), None]
        for _ in range(3):
            await bot.card_tick(self.ctx)
        self.assertEqual([r[3] for r in self.rows[1:]], ["retry", "posted"])
        self.ctx.bot.send_message.assert_not_awaited()

    async def test_noon_and_early(self):
        clock = self.morning(7, 4)
        await bot.card_tick(self.ctx)
        clock.now.return_value = clock.now.return_value.replace(hour=12, minute=0)
        await bot.card_tick(self.ctx)
        self.ctx.bot.send_photo.assert_not_awaited()
        bot.STATE.jobs.append_row.assert_not_called()

    async def test_flood_wait_respected(self):
        clock = self.morning()
        self.ctx.bot.send_photo.side_effect = [bot.RetryAfter(600), None]
        await bot.card_tick(self.ctx)
        await bot.card_tick(self.ctx)
        self.ctx.bot.send_photo.assert_awaited_once()
        clock.now.return_value += bot.timedelta(seconds=601)
        await bot.card_tick(self.ctx)
        self.assertEqual(self.ctx.bot.send_photo.await_count, 2)
        self.assertEqual(self.rows[-1][3], "posted")

    async def test_manual_mode_disables_auto(self):
        self.morning()
        bot.STATE.settings.get_all_values.return_value = [["card_mode", "manual"]]
        await bot.card_tick(self.ctx)
        self.ctx.bot.send_photo.assert_not_awaited()
        self.ctx.bot.send_message.assert_not_awaited()

    async def test_manual_wins(self):
        self.morning()
        await bot.publish_manual_card(self.msg, self.ctx)
        await bot.card_tick(self.ctx)
        self.ctx.bot.send_photo.assert_awaited_once()

    async def test_reservation(self):
        self.ctx.job = SimpleNamespace(data=("nurture", AsyncMock(return_value="finished")))
        await bot.scheduled(self.ctx)
        await bot.scheduled(self.ctx)
        self.ctx.job.data[1].assert_awaited_once()
        self.assertEqual(self.rows[1][3], "finished")

    async def test_retry(self):
        self.ctx.bot.send_message.side_effect = [bot.RetryAfter(3), None]
        await bot.deliver(self.ctx.bot, 42, "Тест")
        self.assertEqual(self.ctx.bot.send_message.await_count, 2)
