# import os
# import ssl
# import html
# import re
# import smtplib
# import logging
# from email.mime.multipart import MIMEMultipart
# from email.mime.text import MIMEText
# from typing import Any, Dict, Optional

# from azure.identity import ManagedIdentityCredential
# from azure.keyvault.secrets import SecretClient

# logger = logging.getLogger(__name__)
# logger.setLevel(logging.INFO)


# # =========================
# # 🧹 Reason-for-failure cleanup (email display only)
# # =========================
# # reason_for_failure strings are produced upstream (by the LLM-generated
# # validate_all() or the deterministic Address->Pincode rule) and often
# # include raw row indexes for debugging, e.g.:
# #   "5 pincodes are invalid at indexes [2, 4, 6, 9, 11]"
# #   "Failing row indexes: [2, 4, 6]..."
# # For the EMAIL specifically, we only want the human-readable reason, not
# # the raw index list - so this strips any "index/indexes [...]" fragment
# # right before rendering, without touching the upstream generation logic
# # (which may still want indexes for logs/UI elsewhere).
# _INDEX_FRAGMENT_PATTERN = re.compile(
#     r"[,;]?\s*(?:failing\s+row\s+)?(?:at\s+)?index(?:es)?\s*:?\s*\[[^\]]*\]\.?\.?\.?",
#     re.IGNORECASE,
# )


# def _strip_row_indexes(text: Any) -> Any:
#     """Removes any 'index/indexes [...]' fragment from a reason_for_failure
#     string before it's shown in the email. Leaves everything else (counts,
#     percentages, sample values, etc.) untouched. Safe no-op if no such
#     fragment is present, or if `text` isn't a string.
#     """
#     if not isinstance(text, str):
#         return text
#     cleaned = _INDEX_FRAGMENT_PATTERN.sub("", text)
#     # Tidy up any doubled punctuation/whitespace left behind by the removal.
#     cleaned = re.sub(r"\s{2,}", " ", cleaned)
#     cleaned = re.sub(r"\s+([.,;])", r"\1", cleaned)
#     return cleaned.strip()


# class SMTPConfigError(Exception):
#     """Raised when required SMTP configuration is missing or invalid."""
#     pass


# # =========================
# # 🔐 SMTP config (Azure Key Vault only - no env var fallback)
# # =========================
# # All SMTP configuration is read exclusively from Azure Key Vault via
# # Managed Identity. This means this code only works when actually running
# # on Azure infrastructure (VM, App Service, etc.) with a managed identity
# # that has "Key Vault Secrets User" access to the vault below.
# #
# # Key Vault secret NAMES (note: Key Vault only allows letters/digits/dashes,
# # no underscores):
# #   SMTP-Host, SMTP-Port, SMTP-Username, SMTP-Password
# # Optional:
# #   SMTP-From-Email, SMTP-Use-TLS
# #
# # SMTP_KEY_VAULT_URL is the one exception - it's just an env var that points
# # at WHICH vault to use, not a credential itself. Set it if your vault isn't
# # the same one dq_engine.py uses.

# KEY_VAULT_URL = os.getenv("SMTP_KEY_VAULT_URL", "https://agenticbikeyvault.vault.azure.net/")

# _cached_smtp_config: Optional[Dict[str, Any]] = None
# _secret_client = None


# def _get_secret_client() -> SecretClient:
#     global _secret_client
#     if _secret_client is None:
#         # ManagedIdentityCredential - only works when this code runs ON an
#         # Azure VM/App Service with a managed identity assigned.
#         credential = ManagedIdentityCredential()
#         _secret_client = SecretClient(vault_url=KEY_VAULT_URL, credential=credential)
#     return _secret_client


# def _get_secret(name: str) -> Optional[str]:
#     """Fetches a single secret from Key Vault. Returns None (not an
#     exception) if the secret is missing or the fetch fails - the caller
#     decides what to do about a missing value."""
#     try:
#         client = _get_secret_client()
#         return client.get_secret(name).value
#     except Exception as e:
#         logger.error(f"Failed to fetch secret '{name}' from Key Vault: {e}")
#         return None


# def _get_smtp_config() -> Dict[str, Any]:
#     """Resolves SMTP config entirely from Key Vault secrets. Cached
#     in-process after the first successful resolution, so subsequent emails
#     don't re-hit Key Vault every time.
#     """
#     global _cached_smtp_config
#     if _cached_smtp_config is not None:
#         return _cached_smtp_config

#     host = _get_secret("SMTP-Host")
#     port = _get_secret("SMTP-Port")
#     username = _get_secret("SMTP-Username")
#     password = _get_secret("SMTP-Password")
#     from_email = _get_secret("SMTP-From-Email") or username
#     use_tls_raw = _get_secret("SMTP-Use-TLS") or "true"
#     use_tls = use_tls_raw.strip().lower() != "false"

#     missing = [
#         label for label, val in [
#             ("SMTP-Host", host),
#             ("SMTP-Port", port),
#             ("SMTP-Username", username),
#             ("SMTP-Password", password),
#         ]
#         if not val
#     ]
#     if missing:
#         raise SMTPConfigError(
#             f"Missing required SMTP secret(s) in Key Vault at {KEY_VAULT_URL}: {', '.join(missing)}"
#         )

#     try:
#         port = int(port)
#     except (TypeError, ValueError):
#         raise SMTPConfigError(f"SMTP-Port must be an integer, got: {port!r}")

#     _cached_smtp_config = {
#         "host": host,
#         "port": port,
#         "username": username,
#         "password": password,
#         "from_email": from_email,
#         "use_tls": use_tls,
#     }
#     return _cached_smtp_config


# # =========================
# # ✉️ Email templates
# # =========================

# def _build_issues_email_body(
#     issues: Dict[str, Any],
#     proposed_solutions: Dict[str, Any],
#     source_name: Optional[str] = None,
#     rules_passed: Optional[int] = None,
#     rules_failed: Optional[int] = None,
# ) -> str:
#     failed_count = rules_failed if rules_failed is not None else len(issues)
#     dataset_label = f' "{source_name}"' if source_name else ""

#     lines = [
#         "Hi,",
#         "",
#         f"These are the issues found in the dataset{dataset_label}.",
#         "",
#     ]

#     if rules_passed is not None and rules_failed is not None:
#         lines.append(f"Rules passed: {rules_passed}    Rules failed: {rules_failed}")
#         lines.append("")

#     lines.append(f"{failed_count} issue(s) requiring attention:")
#     lines.append("")

#     for col, entries in issues.items():
#         if isinstance(entries, dict):
#             entries = [entries]
#         elif not isinstance(entries, list):
#             continue

#         for details in entries:
#             if not isinstance(details, dict):
#                 continue
#             solution = details.get("proposed_solution") or proposed_solutions.get(col, "N/A")
#             reason = _strip_row_indexes(details.get("reason_for_failure", "N/A"))
#             lines.extend([
#                 f"Column: {col}",
#                 f"  Rule: {details.get('rule', 'N/A')}",
#                 f"  Reason: {reason}",
#                 f"  Proposed solution: {solution}",
#                 "",
#             ])

#     lines.append("This is an automated Data Quality validation report.")

#     return "\n".join(lines)


# def _build_issues_email_html(
#     issues: Dict[str, Any],
#     proposed_solutions: Dict[str, Any],
#     source_name: Optional[str] = None,
#     rules_passed: Optional[int] = None,
#     rules_failed: Optional[int] = None,
# ) -> str:
#     """Builds an HTML version of the report: greeting, dataset name, a
#     plain-text pass/fail line, and the issues table. Values are HTML-escaped
#     since they come from LLM/user data and must not be interpreted as markup.
#     """
#     esc = html.escape
#     failed_count = rules_failed if rules_failed is not None else len(issues)
#     dataset_label = f' <strong>"{esc(source_name)}"</strong>' if source_name else ""

#     rows = []
#     for col, entries in issues.items():
#         if isinstance(entries, dict):
#             entries = [entries]
#         elif not isinstance(entries, list):
#             continue

#         for details in entries:
#             if not isinstance(details, dict):
#                 continue
#             solution = details.get("proposed_solution") or proposed_solutions.get(col, "N/A")
#             reason = _strip_row_indexes(details.get("reason_for_failure", "N/A"))
#             rows.append(f"""
#                 <tr>
#                   <td style="padding:10px 12px;border:1px solid #e2e2e2;font-weight:600;color:#1a1a1a;">{esc(str(col))}</td>
#                   <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#333333;">{esc(str(details.get('rule', 'N/A')))}</td>
#                   <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#333333;">{esc(str(reason))}</td>
#                   <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#1a6b3c;">{esc(str(solution))}</td>
#                 </tr>
#             """)

#     # Pass/fail summary - plain text line, no colored boxes.
#     summary_html = ""
#     if rules_passed is not None and rules_failed is not None:
#         summary_html = f"""
#         <tr>
#           <td style="padding:0 24px 12px 24px;">
#             <p style="margin:0;color:#333333;font-size:14px;">
#               <strong>Rules passed:</strong> {rules_passed}&nbsp;&nbsp;&nbsp;&nbsp;<strong>Rules failed:</strong> {rules_failed}
#             </p>
#           </td>
#         </tr>
#         """

#     return f"""
#     <html>
#       <body style="margin:0;padding:0;background-color:#f4f5f7;font-family:Arial,Helvetica,sans-serif;">
#         <table role="presentation" width="100%" style="background-color:#f4f5f7;padding:24px 0;">
#           <tr>
#             <td align="center">
#               <table role="presentation" width="700" style="background-color:#ffffff;border-radius:8px;overflow:hidden;border:1px solid #e2e2e2;">
#                 <tr>
#                   <td style="background-color:#1f2937;padding:20px 24px;">
#                     <h2 style="margin:0;color:#ffffff;font-size:18px;">Data Quality Validation Report</h2>
#                   </td>
#                 </tr>
#                 <tr>
#                   <td style="padding:20px 24px 16px 24px;">
#                     <p style="margin:0 0 8px 0;color:#1a1a1a;font-size:14px;">Hi,</p>
#                     <p style="margin:0;color:#444444;font-size:14px;line-height:1.5;">
#                       These are the issues found in the dataset{dataset_label}.
#                       Please review the details below and apply the proposed solutions.
#                     </p>
#                   </td>
#                 </tr>
#                 {summary_html}
#                 <tr>
#                   <td style="padding:0 24px 8px 24px;">
#                     <p style="margin:0;color:#444444;font-size:14px;">
#                       <strong>{failed_count}</strong> issue(s) requiring attention:
#                     </p>
#                   </td>
#                 </tr>
#                 <tr>
#                   <td style="padding:8px 24px 24px 24px;">
#                     <table role="presentation" width="100%" style="border-collapse:collapse;font-size:13px;">
#                       <thead>
#                         <tr style="background-color:#f0f2f5;">
#                           <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Column</th>
#                           <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Rule</th>
#                           <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Reason for Failure</th>
#                           <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Proposed Solution</th>
#                         </tr>
#                       </thead>
#                       <tbody>
#                         {''.join(rows)}
#                       </tbody>
#                     </table>
#                   </td>
#                 </tr>
#                 <tr>
#                   <td style="padding:0 24px 20px 24px;">
#                     <p style="margin:0;color:#8a8a8a;font-size:12px;">
#                       This is an automated Data Quality validation report.
#                     </p>
#                   </td>
#                 </tr>
#               </table>
#             </td>
#           </tr>
#         </table>
#       </body>
#     </html>
#     """


# def send_dq_issues_email(
#     recipient_email: Optional[str],
#     issues: Dict[str, Any],
#     proposed_solutions: Dict[str, Any],
#     source_name: Optional[str] = None,
#     rules_passed: Optional[int] = None,
#     rules_failed: Optional[int] = None,
# ) -> bool:
#     """Sends a DQ issues + proposed-solutions summary email via SMTP.

#     Design choices:
#       - Only sends when there's actually at least one issue - a clean
#         validation run should not trigger an email.
#       - Never raises. Any failure (missing config, no recipient, SMTP error)
#         is logged and this returns False, so a notification problem can
#         never turn a successful validation into a 500 error for the caller.
#       - rules_passed/rules_failed are optional - if omitted, the pass/fail
#         line is simply not shown, and the issue count falls back to
#         len(issues).

#     Returns True if the email was sent, False otherwise.
#     """
#     if not issues:
#         logger.info("No DQ issues found - skipping notification email.")
#         return False

#     if not recipient_email:
#         logger.warning("No recipient email provided - skipping DQ issues notification email.")
#         return False

#     try:
#         config = _get_smtp_config()
#     except SMTPConfigError as e:
#         logger.error(f"Cannot send DQ issues email: {e}")
#         return False

#     subject = (
#         f"Data Quality Validation Report"
#         f"{f' - {source_name}' if source_name else ''}: {len(issues)} issue(s) found"
#     )
#     text_body = _build_issues_email_body(issues, proposed_solutions, source_name, rules_passed, rules_failed)
#     html_body = _build_issues_email_html(issues, proposed_solutions, source_name, rules_passed, rules_failed)

#     # multipart/alternative: email clients render the LAST part they support,
#     # so plain text is attached first (fallback) and HTML last (preferred).
#     message = MIMEMultipart("alternative")
#     message["From"] = config["from_email"]
#     message["To"] = recipient_email
#     message["Subject"] = subject
#     message.attach(MIMEText(text_body, "plain"))
#     message.attach(MIMEText(html_body, "html"))

#     try:
#         if config["use_tls"]:
#             context = ssl.create_default_context()
#             with smtplib.SMTP(config["host"], config["port"]) as server:
#                 server.starttls(context=context)
#                 server.login(config["username"], config["password"])
#                 server.sendmail(config["from_email"], recipient_email, message.as_string())
#         else:
#             context = ssl.create_default_context()
#             with smtplib.SMTP_SSL(config["host"], config["port"], context=context) as server:
#                 server.login(config["username"], config["password"])
#                 server.sendmail(config["from_email"], recipient_email, message.as_string())

#         logger.info(f"DQ issues email sent to {recipient_email} ({len(issues)} issue(s)).")
#         return True

#     except Exception as e:
#         logger.error(f"Failed to send DQ issues email to {recipient_email}: {e}")
#         return False

import os
import ssl
import html
import re
import smtplib
import logging
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Any, Dict, Optional

from dotenv import load_dotenv

# Loads variables from a .env file in the current working directory (or any
# parent directory) into os.environ, for LOCAL TESTING ONLY. Has no effect
# in production if there's no .env file present - safe either way. Add
# .env to .gitignore so credentials never get committed.
load_dotenv()

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


# =========================
# 🧹 Reason-for-failure cleanup (email display only)
# =========================
# reason_for_failure strings are produced upstream (by the LLM-generated
# validate_all() or the deterministic Address->Pincode rule) and often
# include raw row indexes for debugging, e.g.:
#   "5 pincodes are invalid at indexes [2, 4, 6, 9, 11]"
#   "Failing row indexes: [2, 4, 6]..."
# For the EMAIL specifically, we only want the human-readable reason, not
# the raw index list - so this strips any "index/indexes [...]" fragment
# right before rendering, without touching the upstream generation logic
# (which may still want indexes for logs/UI elsewhere).
_INDEX_FRAGMENT_PATTERN = re.compile(
    r"[,;]?\s*(?:failing\s+row\s+)?(?:at\s+)?index(?:es)?\s*:?\s*\[[^\]]*\]\.?\.?\.?",
    re.IGNORECASE,
)


def _strip_row_indexes(text: Any) -> Any:
    """Removes any 'index/indexes [...]' fragment from a reason_for_failure
    string before it's shown in the email. Leaves everything else (counts,
    percentages, sample values, etc.) untouched. Safe no-op if no such
    fragment is present, or if `text` isn't a string.
    """
    if not isinstance(text, str):
        return text
    cleaned = _INDEX_FRAGMENT_PATTERN.sub("", text)
    # Tidy up any doubled punctuation/whitespace left behind by the removal.
    cleaned = re.sub(r"\s{2,}", " ", cleaned)
    cleaned = re.sub(r"\s+([.,;])", r"\1", cleaned)
    return cleaned.strip()


class SMTPConfigError(Exception):
    """Raised when required SMTP environment variables are missing or invalid."""
    pass


# =========================
# 📧 SMTP config (.env / environment variables - LOCAL TESTING)
# =========================
# Required (put these in a .env file in your project root):
#   SMTP_HOST=smtp.gmail.com
#   SMTP_PORT=587
#   SMTP_USERNAME=your_email@gmail.com
#   SMTP_PASSWORD=your_16_char_app_password
# Optional:
#   SMTP_FROM_EMAIL=your_email@gmail.com   (defaults to SMTP_USERNAME if not set)
#   SMTP_USE_TLS=true                      ("true" = STARTTLS on e.g. port 587,
#                                            "false" = implicit TLS via SMTP_SSL, e.g. port 465)

def _get_smtp_config() -> Dict[str, Any]:
    host = os.getenv("SMTP_HOST")
    port = os.getenv("SMTP_PORT")
    username = os.getenv("SMTP_USERNAME")
    password = os.getenv("SMTP_PASSWORD")
    from_email = os.getenv("SMTP_FROM_EMAIL") or username
    use_tls = os.getenv("SMTP_USE_TLS", "true").strip().lower() != "false"

    missing = [
        name for name, val in [
            ("SMTP_HOST", host),
            ("SMTP_PORT", port),
            ("SMTP_USERNAME", username),
            ("SMTP_PASSWORD", password),
        ]
        if not val
    ]
    if missing:
        raise SMTPConfigError(
            f"Missing required SMTP environment variable(s): {', '.join(missing)}. "
            f"Check your .env file."
        )

    try:
        port = int(port)
    except (TypeError, ValueError):
        raise SMTPConfigError(f"SMTP_PORT must be an integer, got: {port!r}")

    return {
        "host": host,
        "port": port,
        "username": username,
        "password": password,
        "from_email": from_email,
        "use_tls": use_tls,
    }


def _build_issues_email_body(
    issues: Dict[str, Any],
    proposed_solutions: Dict[str, Any],
    source_name: Optional[str] = None,
    rules_passed: Optional[int] = None,
    rules_failed: Optional[int] = None,
) -> str:
    failed_count = rules_failed if rules_failed is not None else len(issues)
    dataset_label = f' "{source_name}"' if source_name else ""

    lines = [
        "Hi,",
        "",
        f"These are the issues found in the dataset{dataset_label}.",
        "",
    ]

    if rules_passed is not None and rules_failed is not None:
        lines.append(f"Rules passed: {rules_passed}    Rules failed: {rules_failed}")
        lines.append("")

    lines.append(f"{failed_count} issue(s) requiring attention:")
    lines.append("")

    for col, entries in issues.items():
        if isinstance(entries, dict):
            entries = [entries]
        elif not isinstance(entries, list):
            continue

        for details in entries:
            if not isinstance(details, dict):
                continue
            solution = details.get("proposed_solution") or proposed_solutions.get(col, "N/A")
            reason = _strip_row_indexes(details.get("reason_for_failure", "N/A"))
            lines.extend([
                f"Column: {col}",
                f"  Rule: {details.get('rule', 'N/A')}",
                f"  Reason: {reason}",
                f"  Proposed solution: {solution}",
                "",
            ])

    lines.append("This is an automated Data Quality validation report.")

    return "\n".join(lines)


def _build_issues_email_html(
    issues: Dict[str, Any],
    proposed_solutions: Dict[str, Any],
    source_name: Optional[str] = None,
    rules_passed: Optional[int] = None,
    rules_failed: Optional[int] = None,
) -> str:
    """Builds an HTML version of the report: greeting, dataset name, a
    plain-text pass/fail line, and the issues table (one row per violation).
    Values are HTML-escaped since they come from LLM/user data and must not
    be interpreted as markup.
    """
    esc = html.escape
    failed_count = rules_failed if rules_failed is not None else len(issues)
    dataset_label = f' <strong>"{esc(source_name)}"</strong>' if source_name else ""

    rows = []
    for col, entries in issues.items():
        if isinstance(entries, dict):
            entries = [entries]
        elif not isinstance(entries, list):
            continue

        for details in entries:
            if not isinstance(details, dict):
                continue
            solution = details.get("proposed_solution") or proposed_solutions.get(col, "N/A")
            reason = _strip_row_indexes(details.get("reason_for_failure", "N/A"))
            rows.append(f"""
                <tr>
                  <td style="padding:10px 12px;border:1px solid #e2e2e2;font-weight:600;color:#1a1a1a;">{esc(str(col))}</td>
                  <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#333333;">{esc(str(details.get('rule', 'N/A')))}</td>
                  <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#333333;">{esc(str(reason))}</td>
                  <td style="padding:10px 12px;border:1px solid #e2e2e2;color:#1a6b3c;">{esc(str(solution))}</td>
                </tr>
            """)

    # Pass/fail summary - plain text line, no colored boxes.
    summary_html = ""
    if rules_passed is not None and rules_failed is not None:
        summary_html = f"""
        <tr>
          <td style="padding:0 24px 12px 24px;">
            <p style="margin:0;color:#333333;font-size:14px;">
              <strong>Rules passed:</strong> {rules_passed}&nbsp;&nbsp;&nbsp;&nbsp;<strong>Rules failed:</strong> {rules_failed}
            </p>
          </td>
        </tr>
        """

    return f"""
    <html>
      <body style="margin:0;padding:0;background-color:#f4f5f7;font-family:Arial,Helvetica,sans-serif;">
        <table role="presentation" width="100%" style="background-color:#f4f5f7;padding:24px 0;">
          <tr>
            <td align="center">
              <table role="presentation" width="700" style="background-color:#ffffff;border-radius:8px;overflow:hidden;border:1px solid #e2e2e2;">
                <tr>
                  <td style="background-color:#1f2937;padding:20px 24px;">
                    <h2 style="margin:0;color:#ffffff;font-size:18px;">Data Quality Validation Report</h2>
                  </td>
                </tr>
                <tr>
                  <td style="padding:20px 24px 16px 24px;">
                    <p style="margin:0 0 8px 0;color:#1a1a1a;font-size:14px;">Hi,</p>
                    <p style="margin:0;color:#444444;font-size:14px;line-height:1.5;">
                      These are the issues found in the dataset{dataset_label}.
                      Please review the details below and apply the proposed solutions.
                    </p>
                  </td>
                </tr>
                {summary_html}
                <tr>
                  <td style="padding:0 24px 8px 24px;">
                    <p style="margin:0;color:#444444;font-size:14px;">
                      <strong>{failed_count}</strong> issue(s) requiring attention:
                    </p>
                  </td>
                </tr>
                <tr>
                  <td style="padding:8px 24px 24px 24px;">
                    <table role="presentation" width="100%" style="border-collapse:collapse;font-size:13px;">
                      <thead>
                        <tr style="background-color:#f0f2f5;">
                          <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Column</th>
                          <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Rule</th>
                          <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Reason for Failure</th>
                          <th style="padding:10px 12px;border:1px solid #e2e2e2;text-align:left;color:#111827;">Proposed Solution</th>
                        </tr>
                      </thead>
                      <tbody>
                        {''.join(rows)}
                      </tbody>
                    </table>
                  </td>
                </tr>
                <tr>
                  <td style="padding:0 24px 20px 24px;">
                    <p style="margin:0;color:#8a8a8a;font-size:12px;">
                      This is an automated Data Quality validation report.
                    </p>
                  </td>
                </tr>
              </table>
            </td>
          </tr>
        </table>
      </body>
    </html>
    """


def send_dq_issues_email(
    recipient_email: Optional[str],
    issues: Dict[str, Any],
    proposed_solutions: Dict[str, Any],
    source_name: Optional[str] = None,
    rules_passed: Optional[int] = None,
    rules_failed: Optional[int] = None,
) -> bool:
    """Sends a DQ issues + proposed-solutions summary email via SMTP.

    Design choices:
      - Only sends when there's actually at least one issue - a clean
        validation run should not trigger an email.
      - Never raises. Any failure (missing config, no recipient, SMTP error)
        is logged and this returns False, so a notification problem can
        never turn a successful validation into a 500 error for the caller.
      - rules_passed/rules_failed are optional - if omitted, the pass/fail
        line is simply not shown, and the issue count falls back to
        len(issues).

    Returns True if the email was sent, False otherwise.
    """
    if not issues:
        logger.info("No DQ issues found - skipping notification email.")
        return False

    if not recipient_email:
        logger.warning("No recipient email provided - skipping DQ issues notification email.")
        return False

    try:
        config = _get_smtp_config()
    except SMTPConfigError as e:
        logger.error(f"Cannot send DQ issues email: {e}")
        return False

    subject = (
        f"Data Quality Validation Report"
        f"{f' - {source_name}' if source_name else ''}: {len(issues)} issue(s) found"
    )
    text_body = _build_issues_email_body(issues, proposed_solutions, source_name, rules_passed, rules_failed)
    html_body = _build_issues_email_html(issues, proposed_solutions, source_name, rules_passed, rules_failed)

    # multipart/alternative: email clients render the LAST part they support,
    # so plain text is attached first (fallback) and HTML last (preferred).
    message = MIMEMultipart("alternative")
    message["From"] = config["from_email"]
    message["To"] = recipient_email
    message["Subject"] = subject
    message.attach(MIMEText(text_body, "plain"))
    message.attach(MIMEText(html_body, "html"))

    try:
        if config["use_tls"]:
            context = ssl.create_default_context()
            with smtplib.SMTP(config["host"], config["port"]) as server:
                server.starttls(context=context)
                server.login(config["username"], config["password"])
                server.sendmail(config["from_email"], recipient_email, message.as_string())
        else:
            context = ssl.create_default_context()
            with smtplib.SMTP_SSL(config["host"], config["port"], context=context) as server:
                server.login(config["username"], config["password"])
                server.sendmail(config["from_email"], recipient_email, message.as_string())

        logger.info(f"DQ issues email sent to {recipient_email} ({len(issues)} issue(s)).")
        return True

    except Exception as e:
        logger.error(f"Failed to send DQ issues email to {recipient_email}: {e}")
        return False