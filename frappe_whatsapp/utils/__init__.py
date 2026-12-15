"""Run on each event."""
import frappe

from frappe.core.doctype.server_script.server_script_utils import EVENT_MAP


def run_server_script_for_doc_event(doc, event):
    """Run on each event."""
    if event not in EVENT_MAP:
        return

    if frappe.flags.in_install:
        return

    if frappe.flags.in_migrate:
        return
    
    if frappe.flags.in_uninstall:
        return

    notification = get_notifications_map().get(
        doc.doctype, {}
    ).get(EVENT_MAP[event], None)

    if notification:
        # run all scripts for this doctype + event
        for notification_name in notification:
            frappe.get_doc(
                "WhatsApp Notification",
                notification_name
            ).send_template_message(doc)


def get_notifications_map():
    """Get mapping."""
    if frappe.flags.in_patch and not frappe.db.table_exists("WhatsApp Notification"):
        return {}

    notification_map = {}
    enabled_whatsapp_notifications = frappe.get_all(
        "WhatsApp Notification",
        fields=("name", "reference_doctype", "doctype_event", "notification_type"),
        filters={"disabled": 0},
    )
    for notification in enabled_whatsapp_notifications:
        if notification.notification_type == "DocType Event":
            notification_map.setdefault(
                notification.reference_doctype, {}
            ).setdefault(
                notification.doctype_event, []
            ).append(notification.name)

    frappe.cache().set_value("whatsapp_notification_map", notification_map)

    return notification_map


def trigger_whatsapp_notifications_all():
    """Run all."""
    trigger_whatsapp_notifications("All")


def trigger_whatsapp_notifications_hourly():
    """Run hourly."""
    trigger_whatsapp_notifications("Hourly")


def trigger_whatsapp_notifications_daily():
    """Run daily."""
    trigger_whatsapp_notifications("Daily")


def trigger_whatsapp_notifications_weekly():
    """Trigger notification."""
    trigger_whatsapp_notifications("Weekly")


def trigger_whatsapp_notifications_monthly():
    """Trigger notification."""
    trigger_whatsapp_notifications("Monthly")


def trigger_whatsapp_notifications_yearly():
    """Trigger notification."""
    trigger_whatsapp_notifications("Yearly")


def trigger_whatsapp_notifications_hourly_long():
    """Trigger notification."""
    trigger_whatsapp_notifications("Hourly Long")


def trigger_whatsapp_notifications_daily_long():
    """Trigger notification."""
    trigger_whatsapp_notifications("Daily Long")


def trigger_whatsapp_notifications_weekly_long():
    """Trigger notification."""
    trigger_whatsapp_notifications("Weekly Long")


def trigger_whatsapp_notifications_monthly_long():
    """Trigger notification."""
    trigger_whatsapp_notifications("Monthly Long")


def trigger_whatsapp_notifications(event):
    """Run cron."""
    wa_notify_list = frappe.get_list(
        "WhatsApp Notification",
        filters={
            "event_frequency": event,
            "disabled": 0,
        }
    )

    for wa in wa_notify_list:
        frappe.get_doc(
            "WhatsApp Notification",
            wa.name,
        ).send_scheduled_message()

def get_whatsapp_account(phone_id=None, account_type='incoming'):
    """Return the account that owns phone_id, or the default account when no phone_id is given.

    An unknown phone_id returns None. Falling back to the default account would file
    another number's messages under it.
    """
    if phone_id:
        account_name = frappe.db.get_value('WhatsApp Account', {'phone_id': phone_id}, 'name')
        return frappe.get_doc("WhatsApp Account", account_name) if account_name else None

    account_field_type = 'is_default_incoming' if account_type =='incoming' else 'is_default_outgoing' 
    default_account_name = frappe.db.get_value('WhatsApp Account', {account_field_type: 1}, 'name')
    if default_account_name:
        return frappe.get_doc("WhatsApp Account", default_account_name)

    return None

def get_accounts_sharing_templates(account):
    """Return the accounts in the same WhatsApp Business Account (WABA), which owns the templates."""
    business_id = frappe.db.get_value("WhatsApp Account", account, "business_id")
    if not business_id:
        return [account]
    return frappe.get_all("WhatsApp Account", filters={"business_id": business_id}, pluck="name")


def get_template_for_account(template, account):
    """Return the template record that can be sent from account, or None.

    That is the template itself when the account's WABA owns it, else its approved copy
    (same Meta name and language) in that WABA.
    """
    row = frappe.db.get_value(
        "WhatsApp Templates", template, ["actual_name", "language_code", "whatsapp_account"], as_dict=True
    )
    if not row:
        return None

    accounts = get_accounts_sharing_templates(account)
    owner = row.whatsapp_account or frappe.db.get_value("WhatsApp Account", {"is_default_incoming": 1}, "name")
    if owner in accounts:
        return template

    return frappe.db.get_value(
        "WhatsApp Templates",
        {
            "actual_name": row.actual_name or template,
            "language_code": row.language_code,
            "status": "APPROVED",
            "whatsapp_account": ["in", accounts],
        },
        "name",
    )


def format_number(number):
    """Format number."""
    if number.startswith("+"):
        number = number[1 : len(number)]

    return number