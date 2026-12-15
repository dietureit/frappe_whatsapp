"""Create whatsapp template."""

# Copyright (c) 2022, Shridhar Patil and contributors
# For license information, please see license.txt
import os
import json
import frappe
import magic
from frappe.model.document import Document
from frappe.integrations.utils import make_post_request, make_request
from frappe.desk.form.utils import get_pdf_link

from frappe_whatsapp.utils import get_accounts_sharing_templates, get_whatsapp_account

class WhatsAppTemplates(Document):
    """Create whatsapp template."""

    def validate(self):
        self.set_whatsapp_account()
        if not self.language_code or self.has_value_changed("language"):
            lang_code = frappe.db.get_value("Language", self.language) or "en"
            self.language_code = lang_code.replace("-", "_")

        if self.header_type in ["IMAGE", "DOCUMENT"] and self.sample:
            self.get_session_id()
            self.get_media_id()

        if not self.is_new():
            self.update_template()

    def set_whatsapp_account(self):
        """Set whatsapp account to default if missing"""
        if not self.whatsapp_account:
            default_whatsapp_account = get_whatsapp_account()
            if not default_whatsapp_account:
                throw(_("Please set a default outgoing WhatsApp Account or Select available WhatsApp Account"))
            else:
                self.whatsapp_account = default_whatsapp_account.name

    def get_session_id(self):
        """Upload media."""
        self.get_settings()
        file_path = self.get_absolute_path(self.sample)
        mime = magic.Magic(mime=True)
        file_type = mime.from_file(file_path)

        payload = {
            'file_length': os.path.getsize(file_path),
            'file_type': file_type,
            'messaging_product': 'whatsapp'
        }

        response = make_post_request(
            f"{self._url}/{self._version}/{self._app_id}/uploads",
            headers=self._headers,
            data=json.loads(json.dumps(payload))
        )
        self._session_id = response['id']

    def get_media_id(self):
        self.get_settings()

        headers = {
                "authorization": f"OAuth {self._token}"
            }
        file_name = self.get_absolute_path(self.sample)
        with open(file_name, mode='rb') as file: # b is important -> binary
            file_content = file.read()

        payload = file_content
        response = make_post_request(
            f"{self._url}/{self._version}/{self._session_id}",
            headers=headers,
            data=payload
        )

        self._media_id = response['h']

    def get_absolute_path(self, file_name):
        if(file_name.startswith('/files/')):
            file_path = f'{frappe.utils.get_bench_path()}/sites/{frappe.utils.get_site_base_path()[2:]}/public{file_name}'
        if(file_name.startswith('/private/')):
            file_path = f'{frappe.utils.get_bench_path()}/sites/{frappe.utils.get_site_base_path()[2:]}{file_name}'
        return file_path


    def after_insert(self):
        if self.template_name:
            self.actual_name = self.template_name.lower().replace(" ", "_")

        self.get_settings()
        data = {
            "name": self.actual_name,
            "language": self.language_code,
            "category": self.category,
            "components": [],
        }

        body = {
            "type": "BODY",
            "text": self.template,
        }
        if self.sample_values:
            body.update({"example": {"body_text": [self.sample_values.split(",")]}})

        data["components"].append(body)
        if self.header_type:
            data["components"].append(self.get_header())

        # add footer
        if self.footer:
            data["components"].append({"type": "FOOTER", "text": self.footer})

        # add buttons
        if self.buttons:
            button_block = {"type": "BUTTONS", "buttons": []}
            for btn in self.buttons:
                b = {"type": btn.button_type, "text": btn.button_label}

                if btn.button_type == "Visit Website":
                    b["type"] = "URL"
                    b["url"] = btn.website_url
                    if btn.url_type == "Dynamic" and btn.example_url:
                        b["example"] = btn.example_url.split(",")
                elif btn.button_type == "Call Phone":
                    b["type"] = "PHONE_NUMBER"
                    b["phone_number"] = btn.phone_number
                elif btn.button_type == "Quick Reply":
                    b["type"] = "QUICK_REPLY"

                button_block["buttons"].append(b)

            data["components"].append(button_block)

        try:
            response = make_post_request(
                f"{self._url}/{self._version}/{self._business_id}/message_templates",
                headers=self._headers,
                data=json.dumps(data),
            )
            self.id = response["id"]
            self.status = response["status"]
            self.db_update()
        except Exception as e:
            res = frappe.flags.integration_request.json().get("error", {})
            error_message = res.get("error_user_msg", res.get("message"))
            frappe.throw(
                msg=error_message,
                title=res.get("error_user_title", "Error"),
            )

    def update_template(self):
        """Update template to meta."""
        self.get_settings()
        data = {"components": []}

        body = {
            "type": "BODY",
            "text": self.template,
        }
        if self.sample_values:
            body.update({"example": {"body_text": [self.sample_values.split(",")]}})
        data["components"].append(body)
        if self.header_type:
            data["components"].append(self.get_header())
        if self.footer:
            data["components"].append({"type": "FOOTER", "text": self.footer})
        if self.buttons:
            button_block = {"type": "BUTTONS", "buttons": []}
            for btn in self.buttons:
                b = {"type": btn.button_type, "text": btn.button_label}

                if btn.button_type == "Visit Website":
                    b["type"] = "URL"
                    b["url"] = btn.website_url
                    if btn.url_type == "Dynamic" and btn.example_url:
                        b["example"] = btn.example_url.split(",")
                elif btn.button_type == "Call Phone":
                    b["type"] = "PHONE_NUMBER"
                    b["phone_number"] = btn.phone_number
                elif btn.button_type == "Quick Reply":
                    b["type"] = "QUICK_REPLY"

                button_block["buttons"].append(b)

            data["components"].append(button_block)

        try:
            # post template to meta for update
            make_post_request(
                f"{self._url}/{self._version}/{self.id}",
                headers=self._headers,
                data=json.dumps(data),
            )
        except Exception as e:
            raise e
            # res = frappe.flags.integration_request.json()['error']
            # frappe.throw(
            #     msg=res.get('error_user_msg', res.get("message")),
            #     title=res.get("error_user_title", "Error"),
            # )

    def get_settings(self):
        """Get whatsapp settings."""
        settings = frappe.get_doc("WhatsApp Account", self.whatsapp_account)
        self._token = settings.get_password("token")
        self._url = settings.url
        self._version = settings.version
        self._business_id = settings.business_id
        self._app_id = settings.app_id

        self._headers = {
            "authorization": f"Bearer {self._token}",
            "content-type": "application/json",
        }

    def on_trash(self):
        self.get_settings()
        url = f"{self._url}/{self._version}/{self._business_id}/message_templates?name={self.actual_name}"
        if self.id:
            # Without the id, Meta deletes the template in every language
            url += f"&hsm_id={self.id}"
        try:
            make_request("DELETE", url, headers=self._headers)
        except Exception:
            res = frappe.flags.integration_request.json().get("error", {})
            if res.get("error_user_title") == "Message Template Not Found":
                frappe.msgprint(
                    "Deleted locally", res.get("error_user_title", "Error"), alert=True
                )
            else:
                frappe.throw(
                    msg=res.get("error_user_msg"),
                    title=res.get("error_user_title", "Error"),
                )

    def get_header(self):
        """Get header format."""
        header = {"type": "header", "format": self.header_type}
        if self.header_type == "TEXT":
            header["text"] = self.header
            if self.sample:
                samples = self.sample.split(", ")
                header.update({"example": {"header_text": samples}})
        else:
            pdf_link = ''
            if not self.sample:
                key = frappe.get_doc(self.doctype, self.name).get_document_share_key()
                link = get_pdf_link(self.doctype, self.name)
                pdf_link = f"{frappe.utils.get_url()}{link}&key={key}"
            header.update({"example": {"header_handle": [self._media_id]}})

        return header

@frappe.whitelist()
def fetch():
    """Fetch templates from meta."""
    """Later improve this code to pass a whatsapp account remove the js funcation so that it is called from whatsapp account doctype """
    whatsapp_accounts = frappe.get_all('WhatsApp Account', filters={'status': 'Active'}, fields=['name', 'token', 'url', 'version', 'business_id'], order_by='creation asc')
    if not whatsapp_accounts:
        frappe.throw("No active WhatsApp Account found")

    imported = 0
    updated = 0
    fetched_accounts = set()

    for account in whatsapp_accounts:
        # Numbers of one WABA share their templates, so read each WABA once
        if account.name in fetched_accounts:
            continue
        waba_accounts = get_accounts_sharing_templates(account.name)
        fetched_accounts.update(waba_accounts)

        # get credentials
        token = frappe.get_doc("WhatsApp Account", account.name).get_password("token")
        base_url = account.url
        version = account.version
        business_id = account.business_id

        headers = {"authorization": f"Bearer {token}", "content-type": "application/json"}
        next_url = f"{base_url}/{version}/{business_id}/message_templates"

        try:
            while next_url:
                response = make_request(
                    "GET",
                    next_url,
                    headers=headers,
                )

                for template in response.get("data", []):
                    existing = find_template(template, waba_accounts)
                    if existing:
                        doc = frappe.get_doc("WhatsApp Templates", existing)
                        updated += 1
                    else:
                        doc = new_template(template["name"], template["language"], account.name)
                        imported += 1

                    doc.status = template["status"]
                    doc.language_code = template["language"]
                    doc.category = template["category"]
                    doc.id = template["id"]
                    # Keep the number this template is already sent from
                    doc.whatsapp_account = doc.whatsapp_account or account.name
                    doc.header_type = None
                    doc.header = None
                    doc.footer = None
                    doc.template = None
                    doc.sample_values = None
                    doc.set("buttons", [])
                    frappe.db.delete("WhatsApp Button", {"parent": doc.name, "parenttype": "WhatsApp Templates"})

                    # update components
                    for component in template.get("components", []):
                        # update header
                        if component["type"] == "HEADER":
                            doc.header_type = component.get("format")

                            # if format is text update sample text
                            if component.get("format") == "TEXT":
                                doc.header = component.get("text")
                        # Update footer text
                        elif component["type"] == "FOOTER":
                            doc.footer = component.get("text")

                        # update template text
                        elif component["type"] == "BODY":
                            doc.template = component.get("text")
                            example = component.get("example") or {}
                            if example.get("body_text"):
                                doc.sample_values = ",".join(example["body_text"][0])

                        # Update buttons
                        elif component["type"] == "BUTTONS":
                            typeMap = {
                                "URL": "Visit Website",
                                "PHONE_NUMBER": "Call Phone",
                                "QUICK_REPLY": "Quick Reply",
                                "FLOW": "Flow"
                            }

                            for i, button in enumerate(component.get("buttons", []), start=1):
                                btn = {}
                                btn["button_type"] = typeMap.get(button["type"], button["type"])
                                btn["button_label"] = button.get("text")
                                btn["sequence"] = i

                                if button["type"] == "URL":
                                    btn["website_url"] = button.get("url")
                                    if "{{" in (btn["website_url"] or ""):
                                        btn["url_type"] = "Dynamic"
                                    else:
                                        btn["url_type"] = "Static"

                                    if button.get("example"):
                                        btn["example_url"] = ",".join(button["example"])
                                elif button["type"] == "PHONE_NUMBER":
                                    btn["phone_number"] = button.get("phone_number")
                                elif button["type"] == "FLOW":
                                    btn["flow"] = button.get("flow")

                                doc.append("buttons", btn)

                    upsert_doc_without_hooks(doc, "WhatsApp Button", "buttons")

                next_url = (response.get("paging") or {}).get("next")

        except Exception as e:
            # Check if frappe.flags.integration_request is set and has a .json() method
            if hasattr(frappe.flags.integration_request, 'json'):
                try:
                    res = frappe.flags.integration_request.json().get("error", {})
                    error_message = res.get("error_user_msg", res.get("message"))
                    frappe.throw(
                        msg=error_message,
                        title=res.get("error_user_title", "Error"),
                    )
                except (json.JSONDecodeError, KeyError):
                    # Handle cases where the response is not valid JSON or lacks the 'error' key
                    frappe.throw(f"An unexpected error occurred while fetching templates: {e}")
            else:
                # Handle cases where frappe.flags.integration_request doesn't exist or isn't a proper response object
                frappe.throw(f"An unexpected server error occurred: {e}")

    return f"Successfully fetched templates from meta. Imported: {imported}, Updated: {updated}"

def find_template(template, waba_accounts):
    """Return our record of a Meta template. Inside one WABA it has its own id, name and language."""
    default_account = frappe.db.get_value("WhatsApp Account", {"is_default_incoming": 1}, "name")
    for filters in (
        {"id": template["id"]},  # still right when someone changed the language of our record
        {"actual_name": template["name"], "language_code": template["language"]},
    ):
        for row in frappe.get_all("WhatsApp Templates", filters=filters, fields=["name", "whatsapp_account"]):
            if (row.whatsapp_account or default_account) in waba_accounts:
                return row.name

def new_template(meta_name, language, account):
    """Return a new record for a Meta template. template_name is our unique label, actual_name is Meta's name."""
    doc = frappe.new_doc("WhatsApp Templates")
    doc.template_name = meta_name
    doc.actual_name = meta_name

    copies = frappe.get_all(
        "WhatsApp Templates",
        filters={"actual_name": meta_name},
        fields=["language_code", "for_doctype", "field_names", "sample"],
        order_by="creation asc",
    )
    if copies:
        doc.template_name = f"{meta_name} ({account}, {language})"
        # Meta doesn't know these settings. Without them the copy would send wrong values
        source = next((c for c in copies if c.language_code == language), copies[0])
        doc.update({field: source[field] for field in ("for_doctype", "field_names", "sample")})

    return doc

def upsert_doc_without_hooks(doc, child_dt, child_field):
    """Insert or update a parent document and its children without hooks."""
    if frappe.db.exists(doc.doctype, doc.name):
        doc.db_update()
        frappe.db.delete(child_dt, {"parent": doc.name, "parenttype": doc.doctype})
    else:
        doc.db_insert()
    for d in doc.get(child_field):
        d.parent = doc.name
        d.parenttype = doc.doctype
        d.parentfield = child_field
        d.db_insert()
    frappe.db.commit()
