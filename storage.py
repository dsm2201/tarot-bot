"""Persistent bot state. All runtime Sheets calls share one worker."""
import asyncio
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone, timedelta
from functools import partial

import gspread

MSK = timezone(timedelta(hours=3))
_worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="sheets")


async def sheets(fn, *args, **kwargs):
    return await asyncio.get_running_loop().run_in_executor(_worker, partial(fn, *args, **kwargs))


def tab(doc, name, headers):
    try:
        ws = doc.worksheet(name)
    except gspread.WorksheetNotFound:
        ws = doc.add_worksheet(title=name, rows=1000, cols=len(headers))
    columns = ws.row_values(1)
    if not columns:
        ws.update(range_name="A1", values=[headers], raw=True)
    elif columns != headers:
        raise ValueError(f"Unexpected columns in {name}")
    return ws


class State:
    def __init__(self):
        self.data = {}
        self.rows = {}
        self.jobs = None
        self.settings = None
        self.requests = None

    def connect(self, doc):
        settings = tab(doc, "bot_settings", ["key", "value"])
        self.jobs = tab(doc, "bot_jobs", ["job", "date_msk", "started", "status"])
        self.requests = tab(doc, "bot_requests", ["created", "user_id", "username", "pack", "question", "status"])
        values = settings.get_all_values()
        self.rows = {row[0]: i for i, row in enumerate(values[1:], 2) if row and row[0]}
        self.data = {key: values[i-1][1] for key, i in self.rows.items() if len(values[i-1]) > 1}
        self.settings = settings

    @staticmethod
    def appended(result):
        return int(re.search(r"!A(\d+)", result["updates"]["updatedRange"]).group(1))

    def put(self, key, value):
        if self.settings is None:
            raise RuntimeError("Storage unavailable")
        if key in self.rows:
            self.settings.update(range_name=f"B{self.rows[key]}", values=[[value]], raw=True)
        else:
            result = self.settings.append_row([key, value], value_input_option="RAW")
            self.rows[key] = self.appended(result)
        self.data[key] = value

    def claim(self, name, today):
        # The earliest appended row wins even if old/new Render instances overlap.
        def first():
            return next((i for i, row in enumerate(self.jobs.get_all_values(), 1)
                         if row[:2] == [name, today]), None)
        if first():
            return None
        row = self.appended(self.jobs.append_row(
            [name, today, datetime.now(MSK).isoformat(), "reserved"], value_input_option="RAW"))
        if first() == row:
            return row
        self.finish(row, "duplicate")
        return None

    def finish(self, row, status):
        self.jobs.update(range_name=f"D{row}", values=[[status]], raw=True)

    def request(self, uid, username, title, text):
        result = self.requests.append_row([datetime.now(MSK).isoformat(), str(uid), username,
                                           title, text, "new"], value_input_option="RAW")
        return self.appended(result)
