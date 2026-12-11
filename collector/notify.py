#!/usr/bin/env python3
"""Email notifications for lob-collector, sent through Gmail.

Needs three files in ~/collector (none of them in git):
  mail_from  the Gmail address that owns the app password
  mail_to    where alerts go (can be the same address)
  mail_pass  a Gmail app password (chmod 600)

  notify.py --test     send a test email
"""
import smtplib
import socket
import sys
from email.message import EmailMessage
from pathlib import Path

APP = Path(__file__).resolve().parent


def configured():
    return all((APP / f).exists() for f in ("mail_from", "mail_to", "mail_pass"))


def send(subject, body):
    """Send one email. Returns True on success; never raises."""
    if not configured():
        print("(email not configured: mail_from / mail_to / mail_pass missing)")
        return False
    try:
        sender = (APP / "mail_from").read_text().strip()
        to = (APP / "mail_to").read_text().strip()
        password = (APP / "mail_pass").read_text().strip().replace(" ", "")
        msg = EmailMessage()
        msg["From"] = sender
        msg["To"] = to
        msg["Subject"] = f"[{socket.gethostname()}] {subject}"
        msg.set_content(body)
    except Exception as e:
        print(f"(email not sent: config unreadable: {e})")
        return False
    errors = []
    # Port 587 (STARTTLS) first, then 465 (SSL), since some networks block one.
    for port in (587, 465):
        stage = "connect"
        try:
            if port == 465:
                s = smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=30)
            else:
                s = smtplib.SMTP("smtp.gmail.com", 587, timeout=30)
            with s:
                if port == 587:
                    stage = "starttls"
                    s.starttls()
                stage = "login"
                s.login(sender, password)
                stage = "send"
                s.send_message(msg)
            return True
        except smtplib.SMTPAuthenticationError as e:
            print(f"(email failed: Gmail refused the login: check mail_from and the app password) {e}")
            return False
        except Exception as e:
            errors.append(f"port {port} at {stage}: {e.__class__.__name__}: {e}")
    print("(email failed: " + " | ".join(errors) + ")")
    return False


if __name__ == "__main__":
    if "--test" in sys.argv:
        ok = send("test email", "If you can read this, lob-collector can email you.")
        print("sent" if ok else "not sent")
        sys.exit(0 if ok else 1)
    print(__doc__)
