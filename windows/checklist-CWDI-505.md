# Checklist: CWDI-505 Excel over ODBC

For the person at the Windows test machine. About 30 minutes. Write down what you see at each step, especially any
message that differs.

## Before you start

1. Start the machine and connect: on the Mac, `~/Developer/handoffs/cloud-trial/windows.sh start`, then
   `windows.sh rdp`.
2. On the Windows machine, open **Windows PowerShell as Administrator** and run (the reviewer gives you the commit):

   ```
   Set-ExecutionPolicy -Scope Process Bypass -Force
   Invoke-WebRequest https://raw.githubusercontent.com/rmansoor/helix-data-services/<commit>/windows/setup-odbc-test.ps1 -OutFile setup-odbc-test.ps1
   .\setup-odbc-test.ps1 -Ref <commit>
   ```

   **You should see:** green PASS lines and a "Done" section. It takes 10–20 minutes the first time (downloads and
   the build). Red FAIL lines are results too: carry on.
3. Open `C:\HelixSandbox\conf\sandbox.properties` in Notepad. It holds the passwords for `analyst` and `viewer`.
   You type them below; never paste them into Jira, Confluence or chat.
4. Excel: Windows Server has no Office. Install Excel from your Microsoft 365 account (office.com, Install apps),
   64-bit, and sign in. If you can't, do steps A–E in **Power BI Desktop** instead (Get Data > ODBC): it uses the
   same Power Query ODBC connector as Excel. Write down which one you used.

## A. The connection

1. Start menu: open **ODBC Data Sources (64-bit)**, tab **System DSN**.
   **You should see:** "Helix Sandbox" with the driver "Apache Arrow Flight SQL ODBC Driver".
2. Select it and choose **Configure**.
   **You should see:** host `localhost`, port `32010`, encryption on, trusted certificates
   `C:\HelixSandbox\conf\server.crt`, no user or password. Close with **Cancel**.
3. In Excel: **Data > Get Data > From Other Sources > From ODBC**. Data source name: **Helix Sandbox**. OK.
4. Excel asks for credentials. Choose **Database** on the left. User name `analyst`, password from
   `sandbox.properties`. **Connect**.
   **You should see:** the Navigator.

## B. Picking the service

1. In the Navigator, open the tree.
   **You should see:** a catalog, the project **main**, and in it **customers**, **orders**, **orders_slow** and
   **type_samples**.
2. Click **orders**.
   **You should see:** a preview with order_id, customer_id, region, status, quantity, unit_price, amount,
   order_date, ordered_at and shipped. Some region cells are empty (NULL).

## C. A filter

1. With **orders** selected, choose **Transform Data** (Power Query opens).
2. Filter **region**: only **North**. Filter **order_date**: Date Filters > After or Equal > 1/1/2024.
3. **Close & Load**.
   **You should see:** a sheet with **98,951** rows (the count shows in the Queries & Connections pane).
   Write down roughly how long the load took.
4. Optional: in Power Query, right-click the last step: is **View Native Query** available? Write down yes or no
   (yes means the filter was sent to Helix as SQL).

## D. A refresh

1. **Data > Refresh All**.
   **You should see:** the same 98,951 rows, no error.
2. In PowerShell run `C:\HelixSandbox\stop-sandbox.ps1`, then **Refresh All** in Excel.
   **You should see:** an error saying the connection failed. Write down the message.
3. Run `C:\HelixSandbox\start-sandbox.ps1`, wait 30 seconds, **Refresh All** again.
   **You should see:** the 98,951 rows again.

## E. A wrong password is refused

1. **Data > Get Data > Data Source Settings**. Select the ODBC source "dsn=Helix Sandbox", **Edit Permissions**,
   **Edit** the credentials: user `analyst`, password `wrong-password`. OK, Close.
2. **Refresh All**.
   **You should see:** an error containing **wrong user name or password**. Write down the whole message.
3. Put the right password back the same way and **Refresh All**: the rows load again.
   (Ten wrong sign-ins within a day lock `analyst` out at this machine; restarting the sandbox clears it.)

## F. Types

1. Load **type_samples** into a new sheet (Get Data > From ODBC > Helix Sandbox > type_samples > Load).
   **You should see:** 4 rows. Row 1: money 1234.5678, day 27/12/2026, moment 27/12/2026 13:45:30, flag TRUE.
   Row 2: the label `Zürich – 東京 – Ελλάδα`. Row 4: empty in every column but id.
   Write down any column that shows as text instead of a number or date.

## G. Microsoft Query (Excel only)

1. **Data > Get Data > From Other Sources > From Microsoft Query**. Choose **Helix Sandbox**.
   Write down what appears: a sign-in window, the driver's settings window, or an error.
2. If you get to the query wizard and it lists no tables, choose **Options** and tick **Views**: Helix services
   are views. Then choose **customers**, all columns, **Finish**, **Return data to Excel**.
   **You should see:** 10,000 rows.

## H. Finish

1. Send back `C:\HelixSandbox\logs\odbc-check.txt` (passwords are masked in it) and your notes for A–G.
2. Stop the machine from the Mac: `windows.sh stop`.
