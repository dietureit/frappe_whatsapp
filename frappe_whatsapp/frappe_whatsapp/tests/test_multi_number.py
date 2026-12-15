# Copyright (c) 2026, Shridhar Patil and contributors
# For license information, please see license.txt

from unittest.mock import patch

import frappe
from frappe.tests.utils import FrappeTestCase

from frappe_whatsapp.frappe_whatsapp.doctype.whatsapp_templates import whatsapp_templates
from frappe_whatsapp.utils import get_template_for_account, get_whatsapp_account
from frappe_whatsapp.utils.webhook import process_payload

# Number A is the default. B has its own WABA. A2 is a second number in A's WABA.
A, A2, B = "MN Account A", "MN Account A2", "MN Account B"
PHONE_ID = {A: "mn-phone-a", A2: "mn-phone-a2", B: "mn-phone-b"}
WABA = {A: "mn-waba-1", A2: "mn-waba-1", B: "mn-waba-2"}


def make_account(name, **values):
	return frappe.get_doc(
		{
			"doctype": "WhatsApp Account",
			"account_name": name,
			"status": "Active",
			"url": "https://graph.example.com",
			"version": "v1",
			"phone_id": PHONE_ID[name],
			"business_id": WABA[name],
			"token": f"token of {name}",
			**values,
		}
	).insert(ignore_permissions=True)


def text_message(sender, message_id, body="Hello"):
	return {"from": sender, "id": message_id, "type": "text", "text": {"body": body}}


def change(account, messages=(), statuses=(), contacts=()):
	phone_id = PHONE_ID.get(account, account)
	return {
		"field": "messages",
		"value": {
			"metadata": {"phone_number_id": phone_id},
			"messages": list(messages),
			"statuses": list(statuses),
			"contacts": [{"wa_id": wa_id, "profile": {"name": name}} for wa_id, name in contacts],
		},
	}


def meta_template(name, language="en", template_id=None, body="Hi {{1}}"):
	return {
		"name": name,
		"language": language,
		"status": "APPROVED",
		"category": "MARKETING",
		"id": template_id or frappe.generate_hash(length=12),
		"components": [{"type": "BODY", "text": body, "example": {"body_text": [["Sara"]]}}],
	}


class MultiNumberTestCase(FrappeTestCase):
	@classmethod
	def setUpClass(cls):
		super().setUpClass()
		# Several hooks commit. Without this the test records would stay on the site
		commit = patch.object(frappe.db, "commit")
		commit.start()
		cls.addClassCleanup(commit.stop)

		make_account(A, is_default_incoming=1, is_default_outgoing=1)
		make_account(A2)
		make_account(B)


class TestDefaultNumber(MultiNumberTestCase):
	def test_default_moves_to_another_number(self):
		for name in (B, A):
			account = frappe.get_doc("WhatsApp Account", name)
			account.update({"is_default_incoming": 1, "is_default_outgoing": 1}).save()

			for field in ("is_default_incoming", "is_default_outgoing"):
				self.assertEqual(frappe.get_all("WhatsApp Account", {field: 1}, pluck="name"), [name])


class TestWebhook(MultiNumberTestCase):
	def account_of(self, message_id):
		return frappe.db.get_value("WhatsApp Message", {"message_id": message_id}, "whatsapp_account")

	def test_each_change_goes_to_its_own_number(self):
		process_payload(
			{
				"entry": [
					{"changes": [change(A, [text_message("97455000001", "mn-1"), text_message("97455000002", "mn-2")])]},
					{"changes": [change(B, [text_message("97455000001", "mn-3")])]},
				]
			}
		)

		self.assertEqual(self.account_of("mn-1"), A)
		self.assertEqual(self.account_of("mn-2"), A)
		self.assertEqual(self.account_of("mn-3"), B)

	def test_unknown_number_is_not_filed_under_the_default(self):
		self.assertIsNone(get_whatsapp_account("mn-phone-unknown"))

		with patch("frappe.log_error") as log_error:
			process_payload(
				{
					"entry": [
						{
							"changes": [
								change("mn-phone-unknown", [text_message("97455000003", "mn-4")]),
								change(B, [text_message("97455000003", "mn-5")]),
							]
						}
					]
				}
			)

		self.assertIsNone(self.account_of("mn-4"))
		self.assertIn("mn-phone-unknown", str(log_error.call_args_list))
		self.assertEqual(self.account_of("mn-5"), B)

	def test_default_account_without_a_phone_id(self):
		self.assertEqual(get_whatsapp_account().name, A)
		self.assertEqual(get_whatsapp_account(account_type="outgoing").name, A)

	def test_each_sender_keeps_their_own_name(self):
		contacts = [("97455000004", "Sara"), ("97455000005", "Omar")]
		messages = [text_message("97455000004", "mn-6"), text_message("97455000005", "mn-7")]
		process_payload({"entry": [{"changes": [change(A, messages, contacts=contacts)]}]})

		names = {
			row.message_id: row.profile_name
			for row in frappe.get_all(
				"WhatsApp Message", {"message_id": ["in", ["mn-6", "mn-7"]]}, ["message_id", "profile_name"]
			)
		}
		self.assertEqual(names, {"mn-6": "Sara", "mn-7": "Omar"})

	def test_every_status_in_a_batch_is_saved(self):
		process_payload(
			{"entry": [{"changes": [change(A, [text_message("97455000006", f"mn-s{i}") for i in (1, 2)])]}]}
		)
		statuses = [{"id": "mn-s1", "status": "delivered"}, {"id": "mn-s2", "status": "read"}]
		process_payload({"entry": [{"changes": [change(A, statuses=statuses)]}]})

		for message_id, status in (("mn-s1", "delivered"), ("mn-s2", "read")):
			self.assertEqual(frappe.db.get_value("WhatsApp Message", {"message_id": message_id}, "status"), status)

	def test_one_broken_message_does_not_stop_the_others(self):
		broken = {"id": "mn-8", "type": "text"}
		with patch("frappe.log_error"):
			process_payload({"entry": [{"changes": [change(B, [broken, text_message("97455000007", "mn-9")])]}]})

		self.assertIsNone(self.account_of("mn-8"))
		self.assertEqual(self.account_of("mn-9"), B)


class TestTemplates(MultiNumberTestCase):
	def fetch(self, templates):
		"""Run fetch() with Meta's answers faked per WABA."""

		def make_request(method, url, **kwargs):
			return {"data": next((rows for waba, rows in templates.items() if f"/{waba}/" in url), [])}

		# Accounts that other tests left on the site must not take part
		get_all = frappe.get_all

		def only_test_accounts(doctype, *args, **kwargs):
			rows = get_all(doctype, *args, **kwargs)
			if doctype == "WhatsApp Account" and kwargs.get("filters", {}).get("status"):
				rows = [row for row in rows if row.name in PHONE_ID]
			return rows

		with (
			patch.object(whatsapp_templates, "make_request", side_effect=make_request) as request,
			patch("frappe.get_all", side_effect=only_test_accounts),
		):
			whatsapp_templates.fetch()
		return request

	def records(self, meta_name):
		return {
			(row.whatsapp_account, row.language_code): row
			for row in frappe.get_all(
				"WhatsApp Templates",
				filters={"actual_name": meta_name},
				fields=["name", "template_name", "template", "id", "whatsapp_account", "language_code", "field_names", "for_doctype"],
			)
		}

	def test_second_waba_does_not_overwrite_the_first(self):
		self.fetch({"mn-waba-1": [meta_template("mn_offer", template_id="a-1", body="A {{1}}")]})
		first = self.records("mn_offer")[(A, "en")]
		frappe.db.set_value("WhatsApp Templates", first.name, {"field_names": "sender_name", "for_doctype": "User"})

		for _ in range(2):  # a second fetch must change nothing
			self.fetch(
				{
					"mn-waba-1": [meta_template("mn_offer", template_id="a-1", body="A {{1}}")],
					"mn-waba-2": [meta_template("mn_offer", template_id="b-1", body="B {{1}}")],
				}
			)
			records = self.records("mn_offer")
			self.assertEqual(set(records), {(A, "en"), (B, "en")})
			self.assertEqual(records[(A, "en")].name, first.name)
			self.assertEqual((records[(A, "en")].id, records[(A, "en")].template), ("a-1", "A {{1}}"))
			self.assertEqual((records[(B, "en")].id, records[(B, "en")].template), ("b-1", "B {{1}}"))

		# The copy fills its placeholders from the same fields
		self.assertEqual(records[(B, "en")].field_names, "sender_name")
		self.assertEqual(records[(B, "en")].for_doctype, "User")

	def test_languages_do_not_overwrite_each_other(self):
		rows = [meta_template("mn_menu", "en", body="Menu"), meta_template("mn_menu", "ar", body="القائمة")]
		self.fetch({"mn-waba-1": rows})
		self.fetch({"mn-waba-1": rows})

		records = self.records("mn_menu")
		self.assertEqual(set(records), {(A, "en"), (A, "ar")})
		self.assertEqual(records[(A, "en")].template, "Menu")
		self.assertEqual(records[(A, "ar")].template, "القائمة")

	def test_numbers_of_one_waba_are_read_once(self):
		request = self.fetch({"mn-waba-1": [meta_template("mn_once")]})

		self.assertEqual(request.call_count, 2)  # two WABAs, three numbers
		self.assertEqual(set(self.records("mn_once")), {(A, "en")})

	def test_template_for_account(self):
		self.fetch(
			{
				"mn-waba-1": [meta_template("mn_both"), meta_template("mn_only_a")],
				"mn-waba-2": [meta_template("mn_both"), meta_template("mn_both", "ar")],
			}
		)
		both, only_a = self.records("mn_both"), self.records("mn_only_a")
		of_a = both[(A, "en")].name

		self.assertEqual(get_template_for_account(of_a, A), of_a)
		self.assertEqual(get_template_for_account(of_a, A2), of_a)
		self.assertEqual(get_template_for_account(of_a, B), both[(B, "en")].name)
		self.assertIsNone(get_template_for_account(only_a[(A, "en")].name, B))
		self.assertIsNone(get_template_for_account("mn_missing", A))

		# Same name but not the same language, or not approved: not a copy
		self.assertIsNone(get_template_for_account(both[(B, "ar")].name, A))
		frappe.db.set_value("WhatsApp Templates", both[(B, "en")].name, "status", "REJECTED")
		self.assertIsNone(get_template_for_account(of_a, B))

	def test_template_without_account_counts_as_the_default_numbers(self):
		self.fetch({"mn-waba-1": [meta_template("mn_old", template_id="old-1")]})
		old = self.records("mn_old")[(A, "en")].name
		frappe.db.set_value("WhatsApp Templates", old, "whatsapp_account", None)

		self.assertEqual(get_template_for_account(old, A), old)
		self.assertIsNone(get_template_for_account(old, B))

		self.fetch({"mn-waba-1": [meta_template("mn_old", template_id="old-1")]})
		self.assertEqual(self.records("mn_old")[(A, "en")].name, old)

	def test_record_is_kept_when_its_language_was_changed_by_hand(self):
		self.fetch({"mn-waba-1": [meta_template("mn_lang", "en_US", template_id="l-1")]})
		name = self.records("mn_lang")[(A, "en_US")].name
		frappe.db.set_value("WhatsApp Templates", name, "language_code", "en")

		self.fetch({"mn-waba-1": [meta_template("mn_lang", "en_US", template_id="l-1")]})
		records = self.records("mn_lang")
		self.assertEqual(set(records), {(A, "en_US")})
		self.assertEqual(records[(A, "en_US")].name, name)

	def test_template_events(self):
		# Like the real ones, these events name no number
		self.fetch({"mn-waba-2": [meta_template("mn_status", template_id="12345678901234567")]})
		name = self.records("mn_status")[(B, "en")].name

		for event, status in (
			("FLAGGED", "APPROVED"),  # a warning, it can still be sent
			("LOCKED", "APPROVED"),  # only editing is blocked
			("PAUSED", "PAUSED"),
			("REINSTATED", "APPROVED"),
			("paused", "PAUSED"),  # Meta's docs use both spellings
			("APPROVED", "APPROVED"),
			("ARCHIVED", "ARCHIVED"),
			("UNARCHIVED", "ARCHIVED"),  # may have been rejected before, only a fetch knows
		):
			with self.subTest(event=event):
				value = {"event": event, "message_template_id": 12345678901234567, "message_template_name": "mn_status"}
				process_payload({"entry": [{"changes": [{"field": "message_template_status_update", "value": value}]}]})
				self.assertEqual(frappe.db.get_value("WhatsApp Templates", name, "status"), status)
