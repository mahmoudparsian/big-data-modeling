# Downloading Course Files

[← Course home](../README.md) · **Course information**

There are **three ways** to get the course files. Pick the one that suits you:

| # | Route | Best for | Account needed? |
|:-:|---|---|:-:|
| 1 | [**GitHub in your web browser**](#1-github-in-your-web-browser) | Reading slides and notebooks online; grabbing a single file | No |
| 2 | [**Download the whole course as one ZIP**](#2-download-the-whole-course-as-one-zip--no-git-needed) | Everything on your laptop, once | No |
| 3 | [**GitHub Desktop**](#3-github-desktop--optional) | Everything on your laptop, updated with one click | Yes (free) |

Routes 2 and 3 give you the same files. Route 2 is all you need; route 3 is
optional.

## 1. GitHub in Your Web Browser

Open the course repository:
**<https://github.com/mahmoudparsian/big-data-modeling>**. No account, nothing to install.

- **Read online:** click through the folders. GitHub shows slides (`.md`),
  `README.md` files and Jupyter notebooks (`.ipynb`) as formatted pages, and
  PDFs in the browser.
- **Download one file:** open the file, then click the **Download raw
  file** button (⤓) at the top right of the file view. A notebook usually
  also needs its data, so to *run* notebooks use route 2 or 3.

## 2. Download the Whole Course as One ZIP — No Git Needed

1. On the [repository page](https://github.com/mahmoudparsian/big-data-modeling), click the green **Code** button →
   **Download ZIP**. The file `big-data-modeling-main.zip` goes to your
   **Downloads** folder. It is **large** (several hundred MB: the Spark and
   MapReduce slides are big), so use a good connection.
2. Unzip it:
   - **Mac:** double-click the ZIP file.
   - **Windows:** right-click it → **Extract All…** → **Extract**.

     > ⚠️ Do **not** just double-click the ZIP and open the notebooks from
     > there. Windows only shows a preview, and the notebooks cannot find
     > their data. Always **Extract All** first.

3. You get the folder `big-data-modeling-main` with the same layout as the
   repository (`slides/`, `data/`, `course_information/`, …). Keep the
   folders as they are, so every notebook finds its data.

**Getting updates:** download the ZIP again. Before you do, **save a copy of
any file you changed**, so the new download doesn't replace your work.

## 3. GitHub Desktop — Optional

The ZIP file of route 2 is all you need. If you would rather get every update
with one click, you can use the free
[GitHub Desktop](https://desktop.github.com/) app (Mac and Windows).
This is **optional**.

**You need a free GitHub account.** GitHub Desktop asks you to sign in.
You won't upload anything: the account is only used to download the course.

**Once: create your GitHub account (about 5 minutes)**

1. Go to [github.com/signup](https://github.com/signup).
2. Enter your email (your SCU email or a personal one), a password, and a
   **username** (it is public, so a professional one, e.g. `jsmith-dev`).
3. Solve the short puzzle, then type the **code GitHub emails you**.
4. If GitHub asks about a plan, choose **Free**. You can skip the
   personalization questions.
5. If GitHub ever asks you to set up **two-factor authentication**, follow
   its steps (an authenticator app on your phone, or a passkey).

Already have a GitHub account? Use it.

**Once: download the course**

1. Install GitHub Desktop and open it.
2. Click **Sign in to GitHub.com**. Your browser opens: sign in with your
   GitHub account and click **Authorize**, then go back to GitHub Desktop.
   If it asks you to **configure Git** (name and email), keep the values
   it suggests and click **Finish**.
3. **File → Clone repository… → URL** tab, paste
   `https://github.com/mahmoudparsian/big-data-modeling`, choose a folder (for
   example `Documents/GitHub`), and click **Clone**.

**Every time: get the newest files (a "pull")**

All in GitHub Desktop, no command line needed:

1. Open GitHub Desktop. At the top left, **Current repository** should
   show the course repository you cloned (if not, click it and choose it).
2. Click **Fetch origin** (top bar). GitHub Desktop checks for new files.
3. If the button now says **Pull origin** (with a number, e.g. "↓ 3"),
   click it. Your folder now has the newest files.
   If the button stays **Fetch origin**, you already have them.

Do this before each class and before you start a lab. To see the files,
click **Repository → Show in Finder** (Mac) or **Show in Explorer**
(Windows).

**Three rules, so updates always work**

1. ⚠️ **Work on a renamed copy, never on the original file.** Marimo and
   Jupyter save your changes into the notebook file itself, and a changed
   original can block the next pull. Before you start a notebook, duplicate
   the file **in the same folder** (Mac Finder: **File → Duplicate**;
   Windows: copy and paste it) and rename the copy, for example
   `lastname_firstname_<original name>.py` (or `.ipynb`). Then open the
   copy, e.g. `marimo edit lastname_firstname_….py`.
   Same folder, so it still finds its data; a pull never touches your copy.
2. **If a pull is blocked by "changes",** you edited an original file.
   In the **Changes** tab (left), right-click that original file →
   **Discard changes…**, then pull again. Your own renamed copies are
   listed there too — leave them alone; they never block a pull. Avoid
   **Discard all changes**: it would also remove your copies (they go to
   the Trash / Recycle Bin).
3. **You still submit your work on Camino**, never through GitHub.

## ❓ Common Questions

**Can I download just one topic folder, like `slides/spark/`?** Not as a
separate ZIP. Download one file at a time (route 1), or the whole course
(route 2 or 3).

**I already use git. Do I need the ZIP?** No — `git clone https://github.com/mahmoudparsian/big-data-modeling.git`, then
`git pull`, gives you the same files.

**Something doesn't download or open?** Ask in class or during office hours
([`office_hours.md`](office_hours.md)).

---

*MSIS-2413 — Big Data Modeling & Analytics — Fall 2026*
