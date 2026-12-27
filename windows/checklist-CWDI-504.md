# Checklist: CWDI-504 Power BI Desktop on the Windows test machine

This checklist takes about 30 minutes. You click; the expected results are given after **Expect:**. Write anything
different in the Results table on the test plan page, with a screenshot.

## Before you start

1. On the Mac, run `~/Developer/handoffs/cloud-trial/windows.sh start`, then connect with Remote Desktop.
2. On the Windows machine, open **Windows PowerShell as Administrator** and run:

   ```powershell
   Set-ExecutionPolicy -Scope Process Bypass -Force
   Invoke-WebRequest https://raw.githubusercontent.com/rmansoor/helix-data-services/<commit>/windows/setup-powerbi-test.ps1 -OutFile setup-powerbi-test.ps1
   .\setup-powerbi-test.ps1 -Ref <commit>
   ```

   Use the commit id the reviewer gives you for `<commit>`.

   **Expect:** the script ends with `Helix Data Services Power BI connector check (CWDI-504): 9 passed, 0 failed`.
   The report is in `C:\HelixSandbox\logs\powerbi-check.txt`.
3. Open `C:\HelixSandbox\conf\sandbox.properties` in Notepad. It holds the sign-ins:
   - `user.analyst=` gives the analyst's password;
   - `user.viewer=` gives the viewer's password;
   - `token.analyst=` gives the analyst's API token.
4. Install **Power BI Desktop**, from the Microsoft Store or from
   https://www.microsoft.com/power-bi/desktop (64-bit), and start it. A Microsoft account is not needed: close the
   sign-in window.
5. In Power BI Desktop:
   1. Go to **File > Options and settings > Options > Security > Data Extensions**.
   2. Choose **(Not Recommended) Allow any extension to load without validation or warning**, then **OK**.
   3. Close Power BI Desktop and start it again.

   The setup script has already copied `Helix.mez` into `Documents\Power BI Desktop\Custom Connectors`.

## A. Connection

1. Go to **Home > Get data > More...**, search for **Helix**, choose **Helix Data Services (Beta)**, then **Connect**.
   Accept the third-party/beta notice.
2. **Server:** `localhost:32010`. Leave **Project** empty. **Data connectivity mode:** **Import**. Then **OK**.
3. In the credentials window, choose **Helix user name and password**.
   - **User name:** `analyst`.
   - **Password:** the `user.analyst` value.

   Then **Connect**.

**Expect:** the Navigator opens with the folder **main**.

## B. Picking the service

1. Open **main**. **Expect:** four views: `customers`, `orders`, `orders_slow` and `type_samples`.
2. Click **orders**. **Expect:** a preview with 10 columns:
   - `order_id`, `customer_id`, `region`, `status`, `quantity`, `unit_price`, `amount`, `order_date`, `ordered_at`
     and `shipped`.
3. Tick **orders** and **customers**, then **Transform Data**.

## C. A filter

1. In Power Query Editor, on **orders**, open the `region` filter and keep only **North**.
2. Open the `order_date` filter and choose **Date Filters > After or equal to**, with `1/1/2024`.
3. Right-click the last step in **Applied Steps**. **View Native Query** must be enabled.
   **Expect:** SQL with `WHERE` on `region` and `order_date`. If it is greyed out, the filter did not fold: note it.
4. Choose **Close & Apply**. **Expect:** in **Table view**, `orders` has **98,951** rows (bottom left).

## D. A refresh

1. Choose **Home > Refresh**. **Expect:** it ends without errors, still with 98,951 rows.
2. In PowerShell run `C:\HelixSandbox\stop-sandbox.ps1`, then **Refresh** again. **Expect:** an error that says the
   connection failed.
3. Run `C:\HelixSandbox\start-sandbox.ps1`, wait 30 seconds, then **Refresh** again. **Expect:** the 98,951 rows are back.

## E. A wrong password is refused

1. Go to **File > Options and settings > Data source settings**, choose `localhost:32010`, then
   **Edit Permissions > Credentials: Edit**.
2. Enter user `analyst` with the password `wrong`, then **Save**, **OK** and **Close**.
3. **Refresh**. **Expect:** Power BI asks for credentials again, or shows an error with **HDS-SIGNIN: wrong user name
   or password**. No data is shown from the failed attempt.
4. Enter the right password. **Refresh** works again.

Ten wrong sign-ins within a day lock `analyst` out on this machine; restarting the sandbox clears it.

## F. API token and the viewer

1. In **Data source settings**, click **Clear Permissions** for `localhost:32010`.
2. Refresh, and sign in with **Helix API token**, using the `token.analyst` value. **Expect:** the refresh works.
3. Clear the permissions again. Choose **Get data > Helix Data Services** with `localhost:32010` and sign in as `viewer`.
   **Expect:** **main** contains only `customers`.

## G. DirectQuery

1. **File > New**. **Get data > Helix Data Services**, `localhost:32010`, **DirectQuery**, sign in as `analyst`.
2. Tick **orders**, then **Load**.
3. Add a **Clustered column chart**:
   - drag `region` to **X-axis**;
   - drag `amount` to **Y-axis** (Sum).

   **Expect:** six columns, including a blank region, drawn within a few seconds.
4. Add a slicer on `status` and click one value. **Expect:** the chart redraws.
5. Open **Performance analyzer** (Optimize tab), then **Start recording** and **Refresh visuals**.
   Expand the chart's **Direct query** line. **Expect:** a SQL query with `GROUP BY`.

## H. Types

1. **File > New**. Import **type_samples**, then **Transform Data**. **Expect:** the column types are:
   - `id`, `whole`, `small`: whole number;
   - `real_number`: decimal number;
   - `money`: fixed decimal or decimal number;
   - `day`: date;
   - `moment`, `precise`: date/time;
   - `flag`: true/false;
   - `label`: text.
2. **Expect** these values:
   - row 2's label shows `Zürich – 東京 – Ελλάδα` correctly;
   - row 3 shows `9999-12-31` for `day`;
   - row 4 is empty apart from `id`.

## When you have finished

- Send back `C:\HelixSandbox\logs\powerbi-check.txt` and the notes and screenshots of anything unexpected.
- Optional: `.\setup-powerbi-test.ps1 -RemoveCertificate` stops trusting the test certificate and stops the sandbox.
- On the Mac, run `~/Developer/handoffs/cloud-trial/windows.sh stop`.
