# PII-Guard
A data governance pipeline that finds sensitive personal data in tables, protects it with role-based masking, and reports who can access it.

> All data in this project is synthetic. No real personal data is used.

## Problem Statement

Organizations store personal data, such as national IDs, phone numbers, and IBANs, across many tables and systems. Often nobody has a clear view of where this data is, whether it is protected, or who is using it. Some columns have unclear names, and some personal data is hidden inside free-text fields. This increases the risk of data leaks and makes it hard to follow data protection rules, such as Saudi Arabia's Personal Data Protection Law (PDPL).

## Solution

PII Guard is an automated pipeline that:

- **Detects** sensitive columns, including columns with unclear names.
- **Protects** them with tags and masking policies, so each role sees only what it should.
- **Reports** which sensitive columns exist, which ones are unprotected, and who accessed them.
- **Runs automatically** as one repeatable workflow.

 ## Status

Work in progress.
