#!/usr/bin/env python3
"""Notifications for lob-collector.

Preferred: ntfy (https://ntfy.sh), over HTTPS, so no mail port can block it.
  ntfy_topic  a long random topic name; subscribe to it in the ntfy app
  mail_to     optional: ntfy also forwards each message to this address
Fallback when ntfy_topic is absent: Gmail SMTP with
  mail_from, mail_to, mail_pass (a Gmail app password)

  notify.py --test     send a test notification
"""
import smtplib
import socket
import sys
import urllib.error
import urllib.request
from email.message import EmailMessage
from pathlib import Path

APP = Path(__file__).resolve().parent


def configured():
    return all((APP / f).exists() for f in ("mail_from", "mail_to", "mail_pass"))


def send_ntfy(subject, body, urgent=False):
    topic = (APP / "ntfy_topic").read_text().strip()
    title = f"[{socket.gethostname()}] {subject}"
    headers = {
        "Title": title.encode("ascii", "replace").decode(),
        "Priority": "high" if urgent else "default",
        "Tags": "warning" if urgent else "white_check_mark",
    }
    mail_to = APP / "mail_to"
    if mail_to.exists():
        headers["Email"] = mail_to.read_text().strip()
    data = body.encode()[:3900]
    for attempt in ("with email", "phone only"):
        try:
            req = urllib.request.Request(f"https://ntfy.sh/{topic}", data=data, headers=headers)
            urllib.request.urlopen(req, timeout=30).read()
            if attempt == "phone only":
                print("(ntfy: sent to the phone; the email copy was refused, see above)")
            return True
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace").strip()
            print(f"(ntfy {attempt} failed: HTTP {e.code}: {detail})")
            if "Email" not in headers:
                return False
            headers.pop("Email")
        except Exception as e:
            print(f"(ntfy failed: {e.__class__.__name__}: {e})")
            return False
    return False


def send(subject, body):
    """Send one notification. Returns True on success; never raises."""
    if (APP / "ntfy_topic").exists():
        urgent = subject.startswith(("PROBLEM", "UPLOAD FAILED")) or "HEALTH PROBLEM" in subject
        return send_ntfy(subject, body, urgent)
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
        ok = send("test notification", "If you can read this, lob-collector can reach you.")
        print("sent" if ok else "not sent")
        sys.exit(0 if ok else 1)
    print(__doc__)
