// Helix.pq: Power BI connector for Helix Data Services (CWDI-504).
//
// It connects with the Apache Arrow ADBC Flight SQL driver that ships with Power BI Desktop and the on-premises data
// gateway, always over TLS. Navigation is Projects > Services, read from Helix's information_schema; selecting a
// service gives a table whose filters, columns, sorts, groups and limits fold into SQL (import and DirectQuery).
//
// The overall structure (Adbc.Connection, SqlView.Generator, the data table view) follows the Microsoft
// DataConnectors sample samples/DuckDbFlightSQL (MIT License, see NOTICE).
[Version = "0.1.0"]
section Helix;

DefaultPort = 32010;

[DataSource.Kind = "Helix", Publish = "Helix.Publish"]
shared Helix.Contents = Value.ReplaceType(HelixImpl, HelixType);

HelixType = type function (
        server as (type text meta [
            Documentation.FieldCaption = "Server",
            Documentation.FieldDescription = "The Helix Data Services host, with :port when it isn't 32010.",
            Documentation.SampleValues = {"helix.example.com", "localhost:32010"}
        ]),
        optional project as (type text meta [
            Documentation.FieldCaption = "Project",
            Documentation.FieldDescription = "Optional: show only this project's services.",
            Documentation.SampleValues = {"main"}
        ])
    ) as table meta [
        Documentation.Name = "Helix Data Services",
        Documentation.LongDescription = "Query Helix data services (published pipeline outputs) with SQL over Arrow "
            & "Flight SQL. Sign in with your Helix user name and password, or with an API token.",
        Documentation.Examples = {[
            Description = "Every project and service the user may see",
            Code = "Helix.Contents(""helix.example.com"")",
            Result = "A navigation table of projects"
        ]}
    ];

HelixImpl = (server as text, optional project as text) as table =>
    let
        Address = ParseServer(server),
        Uri = "grpc+tls://" & Address[Host] & ":" & Text.From(Address[Port]),
        Headers = if project = null or project = "" then [] else [#"adbc.flight.sql.rpc.call_header.project" = project],
        Properties = [uri = Uri] & Headers & CredentialProperties(),
        Connection = Adbc.Connection(AdbcConfig, Properties, [], [ConnectionPoolType = 2]),
        Execute = (sql as text, optional isMetadata as logical) =>
            SignInErrors(() => Connection[ExecuteQuery](sql, null, [IsMetadata = isMetadata = true])),
        GetData = (sql as text, resultType as type, ctx as record) => DataTable(sql, resultType, Execute),
        Generator = SqlView.Generator([Module = "Helix", Signature = Properties], HelixSql[SqlGenerator], GetData),
        Context = [Execute = Execute, Generator = Generator],
        Projects = GetProjects(Context, project)
    in
        Projects;

// ---------------------------------------------------------------- sign-in

CredentialProperties = () =>
    let
        c = Extension.CurrentCredential()
    in
        if c[AuthenticationKind] = "UsernamePassword" then
            [username = c[Username], password = c[Password]]
        else if c[AuthenticationKind] = "Key" then
            [#"adbc.flight.sql.authorization_header" = "Bearer " & c[Key]]
        else
            error Extension.CredentialError(Credential.AccessDenied, "Helix needs a user name and password or an API token");

// Helix refuses a wrong sign-in with HDS-SIGNIN (or HDS-SIGNIN-LOCKED); Power BI then asks for credentials again.
SignInErrors = (run as function) =>
    let
        r = try run()
    in
        if r[HasError] and Text.Contains(r[Error][Message] ?? "", "HDS-SIGNIN") then
            error Extension.CredentialError(Credential.AccessDenied, r[Error][Message])
        else if r[HasError] and Text.Contains(r[Error][Message] ?? "", "nauthenticated") then
            error Extension.CredentialError(Credential.AccessDenied, r[Error][Message])
        else if r[HasError] then
            error r[Error]
        else
            r[Value];

ParseServer = (server as text) as record =>
    let
        trimmed = Text.Trim(server),
        noScheme = List.Last(Text.Split(trimmed, "://")),
        noPath = Text.BeforeDelimiter(noScheme, "/"),
        parts = Text.Split(noPath, ":"),
        port = if List.Count(parts) = 2 then Number.FromText(parts{1}) else DefaultPort
    in
        if parts{0} = "" or List.Count(parts) > 2 then error "Enter the server as host or host:port" else
        [Host = parts{0}, Port = port];

// ---------------------------------------------------------------- navigation: projects > services

GetProjects = (ctx as record, project as nullable text) as table =>
    let
        sql = "SELECT schema_name FROM information_schema.schemata"
            & (if project = null or project = "" then "" else " WHERE LOWER(schema_name) = LOWER(" & Quote(project) & ")")
            & " ORDER BY schema_name",
        rows = Table.Buffer(ctx[Execute](sql, true)),
        named = Table.RenameColumns(rows, {{"schema_name", "Name"}}),
        withData = Table.AddColumn(named, "Data", each GetServices(ctx, [Name]), type table),
        withKind = Table.AddColumn(withData, "ItemKind", each "Folder", type text),
        withItemName = Table.AddColumn(withKind, "ItemName", each "Folder", type text),
        withLeaf = Table.AddColumn(withItemName, "IsLeaf", each false, type logical),
        nav = ToNavigationTable(withLeaf, {"Name"}, "Name", "Data", "ItemKind", "ItemName", "IsLeaf")
    in
        nav;

GetServices = (ctx as record, project as text) as table =>
    let
        sql = "SELECT table_name, table_comment FROM information_schema.tables WHERE table_schema = " & Quote(project)
            & " ORDER BY table_name",
        rows = Table.Buffer(ctx[Execute](sql, true)),
        named = Table.RenameColumns(rows, {{"table_name", "Name"}, {"table_comment", "Description"}}),
        withData = Table.AddColumn(named, "Data", each GetService(ctx, project, [Name]), type table),
        withKind = Table.AddColumn(withData, "ItemKind", each "View", type text),
        withItemName = Table.AddColumn(withKind, "ItemName", each "View", type text),
        withLeaf = Table.AddColumn(withItemName, "IsLeaf", each true, type logical),
        nav = ToNavigationTable(withLeaf, {"Name"}, "Name", "Data", "ItemKind", "ItemName", "IsLeaf"),
        withNative = Table.View(null, [
            GetType = () => Value.Type(nav),
            GetRows = () => nav,
            // picking a service in the navigator happens here, so it never counts as a folding failure
            OnSelectRows = (selector) => Table.SelectRows(nav, selector),
            OnNativeQuery = (query, parameters, options) =>
                if parameters <> null and Record.FieldCount(parameters) > 0 then
                    ...
                else
                    try NativeQuery(ctx, query) catch (e) => error Table.ViewError(e)
        ])
    in
        withNative;

GetService = (ctx as record, project as text, service as text) as table =>
    ctx[Generator]([Kind = "FromTable", Table = [Schema = project, Name = service]], ServiceType(ctx, project, service), []);

ServiceType = (ctx as record, project as text, service as text) as type =>
    let
        sql = "SELECT column_name, data_type, is_nullable, character_maximum_length, numeric_precision, numeric_scale "
            & "FROM information_schema.columns WHERE table_schema = " & Quote(project) & " AND table_name = "
            & Quote(service) & " ORDER BY ordinal_position",
        columns = Table.Buffer(ctx[Execute](sql, true)),
        fields = List.Transform(Table.ToRecords(columns), each [
            Name = [column_name],
            Type = [Type = ColumnType([data_type], [is_nullable], [character_maximum_length], [numeric_precision],
                [numeric_scale]), Optional = false]
        ]),
        row = Type.ForRecord(Record.FromList(List.Transform(fields, each [Type]), List.Transform(fields, each [Name])), false)
    in
        type table row;

ColumnType = (dataType as text, isNullable as text, length, precision, scale) as type =>
    let
        base = Record.FieldOrDefault(HelixSql[TypeFacets], Text.Upper(dataType), type any),
        sized =
            if dataType = "DECIMAL" and precision <> null then
                Type.ReplaceFacets(base, [NativeTypeName = "DECIMAL", NumericPrecisionBase = 10,
                    NumericPrecision = precision, NumericScale = scale ?? 0])
            else if dataType = "VARCHAR" and length <> null then
                Type.ReplaceFacets(base, [NativeTypeName = "VARCHAR", MaxLength = length])
            else
                base
    in
        if isNullable = "YES" then type nullable sized else sized;

// Value.NativeQuery on a project: the SQL runs as written, and steps after it still fold.
NativeQuery = (ctx as record, query as text) as table =>
    let
        shape = Table.Schema(Table.Buffer(ctx[Execute]("SELECT * FROM (" & query & ") AS ""native"" WHERE 1 = 0"))),
        // SqlView needs the native type of every column; the empty result gives its Power Query type
        native = [#"Int64.Type" = "BIGINT", #"Int32.Type" = "INTEGER", #"Int16.Type" = "SMALLINT",
            #"Int8.Type" = "SMALLINT", #"Number.Type" = "DOUBLE", #"Double.Type" = "DOUBLE", #"Single.Type" = "DOUBLE",
            #"Decimal.Type" = "DECIMAL", #"Currency.Type" = "DECIMAL", #"Text.Type" = "VARCHAR",
            #"Logical.Type" = "BOOLEAN", #"Date.Type" = "DATE", #"DateTime.Type" = "TIMESTAMP",
            #"DateTimeZone.Type" = "TIMESTAMP WITH TIME ZONE", #"Time.Type" = "TIME", #"Binary.Type" = "VARBINARY"],
        fields = List.Transform(Table.ToRecords(shape), each [
            Name = [Name],
            Type = [Type = ColumnType(Record.FieldOrDefault(native, [TypeName], "VARCHAR"),
                if [IsNullable] then "YES" else "NO", null, null, null), Optional = false]
        ]),
        row = Type.ForRecord(
            Record.FromList(List.Transform(fields, each [Type]), List.Transform(fields, each [Name])), false),
        resultType = type table row
    in
        ctx[Generator]([Kind = "FromQuery", Query = [Kind = "Verbatim", Query = query], Alias = "native"], resultType, []);

// ---------------------------------------------------------------- data

DataTable = (sql as text, resultType as type, execute as function) as table =>
    Table.View(null, [
        GetType = () => resultType,
        GetRows = () =>
            let
                data = execute(sql),
                names = Table.ColumnNames(#table(resultType, {})),
                renamed = Table.RenameColumns(data, List.Zip({Table.ColumnNames(data), names}), MissingField.Ignore)
            in
                Table.SelectColumns(renamed, names, MissingField.Ignore)
    ]);

ToNavigationTable = (table as table, keyColumns as list, nameColumn as text, dataColumn as text,
        itemKindColumn as text, itemNameColumn as text, isLeafColumn as text) as table =>
    let
        withKey = Type.AddTableKey(Value.Type(table), keyColumns, true) meta [
            NavigationTable.NameColumn = nameColumn,
            NavigationTable.DataColumn = dataColumn,
            NavigationTable.ItemKindColumn = itemKindColumn,
            Preview.DelayColumn = itemNameColumn,
            NavigationTable.IsLeafColumn = isLeafColumn
        ]
    in
        Value.ReplaceType(table, withKey);

Quote = (value as text) as text => "'" & Text.Replace(value, "'", "''") & "'";

// ---------------------------------------------------------------- modules

Extension.LoadExpression = (name as text) =>
    Expression.Evaluate(Text.FromBinary(Extension.Contents(name)), #shared);

AdbcConfig = Extension.LoadExpression("FlightSqlAdbcConfig.pqm");
HelixSql = Extension.LoadExpression("SqlGenerator.pqm");

// ---------------------------------------------------------------- data source

Helix = [
    Type = "Custom",
    // credentials belong to the server; the project only narrows the navigation
    MakeResourcePath = (server, optional project) => server,
    ParseResourcePath = (resourcePath) => {resourcePath},
    TestConnection = (resourcePath) => {"Helix.Contents", resourcePath},
    Authentication = [
        UsernamePassword = [Label = "Helix user name and password"],
        Key = [Label = "Helix API token", KeyLabel = "API token"]
    ],
    // the connection is always TLS; there is no unencrypted option to offer
    SupportsEncryption = false,
    Label = Extension.LoadString("DataSourceLabel")
];

Helix.Publish = [
    Beta = true,
    Category = "Database",
    SupportsDirectQuery = true,
    ButtonText = {Extension.LoadString("ButtonTitle"), Extension.LoadString("ButtonHelp")},
    LearnMoreUrl = "https://github.com/rmansoor/helix-data-services/blob/main/docs/power-bi.md",
    SourceImage = null,
    SourceTypeImage = null
];
