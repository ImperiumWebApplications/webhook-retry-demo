# Webhook retry demo

When a shop or a payment provider tells your app "a new order came in", that message can arrive twice, or at a moment when the next system is down. This small Python demo takes such messages in safely and tries again when a delivery fails.

What the tests show:

- A message with a wrong signature or an old timestamp is refused.
- A message that arrives twice is stored once, also after a restart. The same ID with different content is refused.
- If a delivery fails, it is tried again after 2 and then 4 seconds. After three failures it is set aside for a person to look at.
- If the program stops in the middle of a delivery, that delivery is picked up again.

## Run it

You need Python 3. There is nothing to install.

    python3 workflow.py
    python3 -m unittest -v test_workflow.py

## What it leaves out

- It is the part behind the web address, not the web address itself. A live version needs one, plus monitoring and backups.
- A delivery can happen twice if the program stops right after it. The receiver gets the message's ID, so it can skip a repeat.
- Each provider signs its messages in its own way, so the signature check has to be adapted to yours.
- The secret in `workflow.py` is made up for the demo. A real one belongs in a secret store, never in the code.

This is a demo, not client work. All orders are made up, and I used AI coding tools to build it.
