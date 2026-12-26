// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using EricksonLopez.DistributedLock.Abstractions;
using EricksonLopez.DistributedLock.MariaDb;
using EricksonLopez.DistributedLock.MySql;
using EricksonLopez.DistributedLock.Oracle;
using EricksonLopez.DistributedLock.PostgreSql;
using EricksonLopez.DistributedLock.Redis;
using EricksonLopez.DistributedLock.Sqlite;
using EricksonLopez.DistributedLock.SqlServer;
using FluentAssertions;
using Xunit;

namespace EricksonLopez.DistributedLock.ArchitectureTests;

public sealed class DistributedLockArchitectureTests
{
    private const BindingFlags AllDeclaredFlags =
        BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;

    private static readonly Assembly AbstractionsAssembly = typeof(IDistributedLockProvider).Assembly;
    private static readonly Assembly PostgreSqlAssembly = typeof(PostgresDistributedLockProvider).Assembly;
    private static readonly Assembly SqlServerAssembly = typeof(SqlServerDistributedLockProvider).Assembly;
    private static readonly Assembly MySqlAssembly = typeof(MySqlDistributedLockProvider).Assembly;
    private static readonly Assembly MariaDbAssembly = typeof(MariaDbDistributedLockProvider).Assembly;
    private static readonly Assembly OracleAssembly = typeof(OracleDistributedLockProvider).Assembly;
    private static readonly Assembly SqliteAssembly = typeof(SqliteDistributedLockProvider).Assembly;
    private static readonly Assembly RedisAssembly = typeof(RedisDistributedLockProvider).Assembly;

    private static readonly Assembly[] AllSourceAssemblies =
    [
        AbstractionsAssembly,
        PostgreSqlAssembly,
        SqlServerAssembly,
        MySqlAssembly,
        MariaDbAssembly,
        OracleAssembly,
        SqliteAssembly,
        RedisAssembly
    ];

    private static readonly (Assembly Assembly, string Name, string[] ForbiddenDependencies)[] DialectDependencies =
    [
        (PostgreSqlAssembly, "PostgreSql", ["SqlServer", "MySql", "MariaDb", "Oracle", "Sqlite", "Redis", "Microsoft.Data.SqlClient", "MySqlConnector", "Oracle.ManagedDataAccess", "Microsoft.Data.Sqlite", "StackExchange.Redis"]),
        (SqlServerAssembly, "SqlServer", ["PostgreSql", "MySql", "MariaDb", "Oracle", "Sqlite", "Redis", "Npgsql", "MySqlConnector", "Oracle.ManagedDataAccess", "Microsoft.Data.Sqlite", "StackExchange.Redis"]),
        (MySqlAssembly, "MySql", ["PostgreSql", "SqlServer", "MariaDb", "Oracle", "Sqlite", "Redis", "Npgsql", "Microsoft.Data.SqlClient", "Oracle.ManagedDataAccess", "Microsoft.Data.Sqlite", "StackExchange.Redis"]),
        (MariaDbAssembly, "MariaDb", ["PostgreSql", "SqlServer", "Oracle", "Sqlite", "Redis", "Npgsql", "Microsoft.Data.SqlClient", "Oracle.ManagedDataAccess", "Microsoft.Data.Sqlite", "StackExchange.Redis"]),
        (OracleAssembly, "Oracle", ["PostgreSql", "SqlServer", "MySql", "MariaDb", "Sqlite", "Redis", "Npgsql", "Microsoft.Data.SqlClient", "MySqlConnector", "Microsoft.Data.Sqlite", "StackExchange.Redis"]),
        (SqliteAssembly, "Sqlite", ["PostgreSql", "SqlServer", "MySql", "MariaDb", "Oracle", "Redis", "Npgsql", "Microsoft.Data.SqlClient", "MySqlConnector", "Oracle.ManagedDataAccess", "StackExchange.Redis"]),
        (RedisAssembly, "Redis", ["PostgreSql", "SqlServer", "MySql", "MariaDb", "Oracle", "Sqlite", "Npgsql", "Microsoft.Data.SqlClient", "MySqlConnector", "Oracle.ManagedDataAccess", "Microsoft.Data.Sqlite"])
    ];

    [Fact]
    public void Abstractions_ShouldNotDependOn_ConcreteDriversOrAdapters()
    {
        List<string> violations = FindForbiddenDependencies(
            AbstractionsAssembly,
            "Npgsql",
            "Microsoft.Data.SqlClient",
            "MySqlConnector",
            "Oracle.ManagedDataAccess",
            "Microsoft.Data.Sqlite",
            "StackExchange.Redis",
            "Dapper",
            "EricksonLopez.DistributedLock.PostgreSql",
            "EricksonLopez.DistributedLock.SqlServer",
            "EricksonLopez.DistributedLock.MySql",
            "EricksonLopez.DistributedLock.MariaDb",
            "EricksonLopez.DistributedLock.Oracle",
            "EricksonLopez.DistributedLock.Sqlite",
            "EricksonLopez.DistributedLock.Redis");

        violations.Should().BeEmpty("Abstractions assembly must remain pure without concrete driver or adapter dependencies.");
    }

    [Fact]
    public void DialectAdapters_ShouldNotDependOn_OtherDialectsOrForeignDrivers()
    {
        foreach (var (assembly, name, forbidden) in DialectDependencies)
        {
            string[] forbiddenNamespacePrefixes = forbidden
                .Select(f => f.Contains('.', StringComparison.Ordinal) ? f : $"EricksonLopez.DistributedLock.{f}")
                .ToArray();

            List<string> violations = FindForbiddenDependencies(assembly, forbiddenNamespacePrefixes);

            violations.Should().BeEmpty($"Dialect adapter {name} must not depend on foreign dialects or drivers: {string.Join(", ", forbidden)}");
        }
    }

    [Fact]
    public void AllAssemblies_DefaultScenario_ShouldHaveStandardEricksonLopezPrefixes()
    {
        AbstractionsAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.Abstractions");
        PostgreSqlAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.PostgreSql");
        SqlServerAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.SqlServer");
        MySqlAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.MySql");
        MariaDbAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.MariaDb");
        OracleAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.Oracle");
        SqliteAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.Sqlite");
        RedisAssembly.GetName().Name.Should().Be("EricksonLopez.DistributedLock.Redis");
    }

    [Fact]
    public void AllConcreteProviders_MustImplementIDistributedLockProvider_AndBeSealed()
    {
        Type providerInterface = typeof(IDistributedLockProvider);

        foreach (Assembly asm in AllSourceAssemblies.Where(a => a != AbstractionsAssembly))
        {
            var providerTypes = asm.GetTypes()
                .Where(t => t.IsClass && !t.IsAbstract && providerInterface.IsAssignableFrom(t))
                .ToList();

            providerTypes.Should().NotBeEmpty($"Assembly {asm.GetName().Name} must contain at least one concrete IDistributedLockProvider implementation.");

            foreach (Type providerType in providerTypes)
            {
                providerType.IsSealed.Should().BeTrue($"Provider class '{providerType.FullName}' in {asm.GetName().Name} must be sealed for Native AOT devirtualization.");
            }
        }
    }

    [Fact]
    public void AllConcreteHandles_MustImplementIDistributedLockHandle_AndBeSealed()
    {
        Type handleInterface = typeof(IDistributedLockHandle);

        foreach (Assembly asm in AllSourceAssemblies.Where(a => a != AbstractionsAssembly))
        {
            var handleTypes = asm.GetTypes()
                .Where(t => t.IsClass && !t.IsAbstract && handleInterface.IsAssignableFrom(t))
                .ToList();

            handleTypes.Should().NotBeEmpty($"Assembly {asm.GetName().Name} must contain at least one concrete IDistributedLockHandle implementation.");

            foreach (Type handleType in handleTypes)
            {
                handleType.IsSealed.Should().BeTrue($"Handle class '{handleType.FullName}' in {asm.GetName().Name} must be sealed for Native AOT devirtualization.");
            }
        }
    }

    [Fact]
    public void AllLockOptions_MustFollowNamingConvention_AndBeSealed()
    {
        foreach (Assembly asm in AllSourceAssemblies.Where(a => a != AbstractionsAssembly))
        {
            var optionsTypes = asm.GetTypes()
                .Where(t => t.IsClass && t.Name.Contains("LockOptions", StringComparison.Ordinal))
                .ToList();

            optionsTypes.Should().NotBeEmpty($"Assembly {asm.GetName().Name} must contain lock options type.");

            foreach (Type opt in optionsTypes)
            {
                opt.Name.Should().EndWith("LockOptions", $"Options class '{opt.Name}' must end with LockOptions.");
                opt.IsSealed.Should().BeTrue($"Options class '{opt.Name}' must be sealed.");
            }
        }
    }

    [Fact]
    public void AllInterfaces_DefaultScenario_MustStartWithI()
    {
        foreach (Assembly asm in AllSourceAssemblies)
        {
            var interfaces = asm.GetTypes().Where(t => t.IsInterface).ToList();
            foreach (Type iface in interfaces)
            {
                iface.Name.Should().StartWith("I", $"Interface '{iface.Name}' in assembly '{asm.GetName().Name}' must start with 'I'.");
            }
        }
    }

    [Fact]
    public void AllSourceAssemblies_DefaultScenario_MustNotContainObsoleteTypesOrMembers()
    {
        foreach (Assembly asm in AllSourceAssemblies)
        {
            var obsoleteTypes = asm.GetTypes()
                .Where(t => t.GetCustomAttribute<ObsoleteAttribute>() is not null)
                .Select(t => t.FullName)
                .ToList();

            obsoleteTypes.Should().BeEmpty($"Assembly {asm.GetName().Name} contains [Obsolete] types: {string.Join(", ", obsoleteTypes)}");

            var obsoleteMembers = asm.GetTypes()
                .SelectMany(t => t.GetMembers(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly))
                .Where(m => m.GetCustomAttribute<ObsoleteAttribute>() is not null)
                .Select(m => $"{m.DeclaringType?.Name}.{m.Name}")
                .ToList();

            obsoleteMembers.Should().BeEmpty($"Assembly {asm.GetName().Name} contains [Obsolete] members: {string.Join(", ", obsoleteMembers)}");
        }
    }

    private static string FindRepositoryRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Directory.Build.props")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("Repository root could not be located.");
    }

    [Fact]
    public void AllSourceFiles_MustHave_MitLicenseHeader()
    {
        string root = FindRepositoryRoot();
        var csFiles = Directory.GetFiles(root, "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .ToList();

        csFiles.Should().NotBeEmpty();

        var missing = new List<string>();
        foreach (string file in csFiles)
        {
            string firstLine = File.ReadLines(file).FirstOrDefault() ?? string.Empty;
            if (firstLine.Trim() != "// Copyright © Erickson Lopez. MIT License.")
            {
                missing.Add(Path.GetRelativePath(root, file));
            }
        }

        missing.Should().BeEmpty("all C# source and test files must begin with the standard MIT License header.");
    }

    [Fact]
    public void AllSourceFiles_MustHave_OneTopLevelTypePerFile()
    {
        string root = FindRepositoryRoot();
        var csFiles = Directory.GetFiles(root, "*.cs", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .ToList();

        var violations = new List<string>();
        foreach (string file in csFiles)
        {
            var lines = File.ReadAllLines(file);
            var topTypes = new List<string>();
            foreach (string line in lines)
            {
                var match = System.Text.RegularExpressions.Regex.Match(
                    line,
                    @"^(public|internal)?\s*(sealed|abstract|static|readonly)?\s*(class|interface|struct|record|enum|delegate)\s+([A-Za-z0-9_]+)");
                if (match.Success)
                {
                    topTypes.Add(match.Groups[4].Value);
                }
            }

            if (topTypes.Count > 1)
            {
                violations.Add($"{Path.GetRelativePath(root, file)} contains [{string.Join(", ", topTypes)}]");
            }
        }

        violations.Should().BeEmpty("every C# file must declare at most one top-level type.");
    }

    [Fact]
    public void AllDocumentationFiles_MustFollow_KebabCaseNaming()
    {
        string root = FindRepositoryRoot();
        var mdFiles = Directory.GetFiles(root, "*.md", SearchOption.AllDirectories)
            .Where(f => !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}coveragereport", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}StrykerOutput", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(Path.GetFileName(f), "AUDIT.md", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}.agents{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}.git{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .ToList();

        var standardExceptions = new HashSet<string>(StringComparer.Ordinal)
        {
            "README.md",
            "LICENSE",
            "SECURITY.md",
            "SUPPORT.md",
            "CONTRIBUTING.md",
            "CHANGELOG.md",
            "CODE_OF_CONDUCT.md",
            "PULL_REQUEST_TEMPLATE.md"
        };

        var nonKebabCase = new List<string>();
        foreach (string file in mdFiles)
        {
            string fileName = Path.GetFileName(file);
            if (standardExceptions.Contains(fileName))
            {
                continue;
            }

            string nameWithoutExt = Path.GetFileNameWithoutExtension(file);
            bool isKebab = System.Text.RegularExpressions.Regex.IsMatch(nameWithoutExt, @"^[a-z0-9]+(-[a-z0-9]+)*$");
            if (!isKebab)
            {
                nonKebabCase.Add(Path.GetRelativePath(root, file));
            }
        }

        nonKebabCase.Should().BeEmpty("all documentation files outside standard tooling conventions must adhere to lowercase kebab-case naming.");
    }

    [Fact]
    public void Documentation_MustInclude_SupportEmail()
    {
        string root = FindRepositoryRoot();
        string[] requiredFiles = ["SECURITY.md", "CONTRIBUTING.md", "README.md"];

        foreach (string relativeFile in requiredFiles)
        {
            string fullPath = Path.Combine(root, relativeFile);
            File.Exists(fullPath).Should().BeTrue($"{relativeFile} must exist.");

            string text = File.ReadAllText(fullPath);
            text.Should().Contain("ericksonlopezf@gmail.com", $"{relativeFile} must provide the official maintainer support email.");
        }
    }

    [Fact]
    public void AllCodeAndDocumentation_DefaultScenario_MustBeInEnglish()
    {
        string root = FindRepositoryRoot();
        var files = Directory.GetFiles(root, "*.*", SearchOption.AllDirectories)
            .Where(f => (f.EndsWith(".cs", StringComparison.OrdinalIgnoreCase) || f.EndsWith(".md", StringComparison.OrdinalIgnoreCase)) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}coveragereport", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}StrykerOutput", StringComparison.OrdinalIgnoreCase) &&
                        !string.Equals(Path.GetFileName(f), "AUDIT.md", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}.agents{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}.git{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.EndsWith("DistributedLockArchitectureTests.cs", StringComparison.OrdinalIgnoreCase))
            .ToList();

        var spanishRegex = new System.Text.RegularExpressions.Regex(@"[\u00e1\u00e9\u00ed\u00f3\u00fa\u00c1\u00c9\u00cd\u00d3\u00da\u00f1\u00d1\u00bf\u00a1]", System.Text.RegularExpressions.RegexOptions.Compiled);
        var violations = new List<string>();

        foreach (string file in files)
        {
            var lines = File.ReadAllLines(file);
            for (int i = 0; i < lines.Length; i++)
            {
                if (spanishRegex.IsMatch(lines[i]))
                {
                    violations.Add($"{Path.GetRelativePath(root, file)}:{i + 1} -> {lines[i].Trim()}");
                    break;
                }
            }
        }

        violations.Should().BeEmpty("code, comments, XML docs, and markdown documentation must use consistent technical English without Spanish characters.");
    }

    [Fact]
    public void NoWarn_DefaultScenario_MustNotSuppressMandatoryRules()
    {
        string root = FindRepositoryRoot();
        var projectFiles = Directory.GetFiles(root, "*.*", SearchOption.AllDirectories)
            .Where(f => (f.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase) || f.EndsWith(".props", StringComparison.OrdinalIgnoreCase)) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase) &&
                        !f.Contains($"{Path.DirectorySeparatorChar}samples{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .ToList();

        string[] forbiddenSuppressedRules = ["IDE1006", "CA1707", "CA1852", "CA1305", "CS0619", "CS0618", "xUnit1051", "CS1591", "CS159", "CS0159", "NU1901", "NU1902", "NU1903", "NU1904"];
        var violations = new List<string>();

        foreach (string file in projectFiles)
        {
            string content = File.ReadAllText(file);
            var matches = System.Text.RegularExpressions.Regex.Matches(content, @"<NoWarn>(.*?)</NoWarn>", System.Text.RegularExpressions.RegexOptions.Singleline);
            foreach (System.Text.RegularExpressions.Match match in matches)
            {
                string noWarnVal = match.Groups[1].Value;
                foreach (string rule in forbiddenSuppressedRules)
                {
                    if (System.Text.RegularExpressions.Regex.IsMatch(noWarnVal, $@"\b{rule}\b", System.Text.RegularExpressions.RegexOptions.IgnoreCase))
                    {
                        violations.Add($"{Path.GetRelativePath(root, file)} suppresses mandatory rule '{rule}' via <NoWarn>.");
                    }
                }
            }
        }

        violations.Should().BeEmpty("mandatory analyzers must never be silenced via <NoWarn> in project files.");
    }

    private static bool MatchesPrefix(string? value, string prefix) =>
        !string.IsNullOrEmpty(value) &&
        (string.Equals(value, prefix, StringComparison.Ordinal) ||
         value.StartsWith(prefix + ".", StringComparison.Ordinal));

    private static List<string> FindForbiddenDependencies(Assembly assembly, params string[] forbiddenPrefixes)
    {
        var violations = new HashSet<string>(StringComparer.Ordinal);

        foreach (AssemblyName referencedAssembly in assembly.GetReferencedAssemblies())
        {
            foreach (string forbidden in forbiddenPrefixes)
            {
                if (MatchesPrefix(referencedAssembly.Name, forbidden))
                {
                    violations.Add($"AssemblyRef:{referencedAssembly.Name}");
                }
            }
        }

        foreach (Type sourceType in assembly.GetTypes())
        {
            var visited = new HashSet<Type>();
            InspectTypeReferences(assembly, sourceType, sourceType, forbiddenPrefixes, visited, violations);
        }

        return [.. violations];
    }

    private static void InspectTypeReferences(
        Assembly owningAssembly,
        Type ownerType,
        Type? candidate,
        string[] forbiddenPrefixes,
        HashSet<Type> visited,
        HashSet<string> violations)
    {
        if (candidate is null)
        {
            return;
        }

        while (candidate.HasElementType)
        {
            candidate = candidate.GetElementType()!;
        }

        if (candidate.IsGenericParameter)
        {
            if (!visited.Add(candidate))
            {
                return;
            }

            foreach (Type constraint in candidate.GetGenericParameterConstraints())
            {
                InspectTypeReferences(owningAssembly, ownerType, constraint, forbiddenPrefixes, visited, violations);
            }

            return;
        }

        if (!visited.Add(candidate))
        {
            return;
        }

        if (candidate.IsGenericType)
        {
            foreach (Type genericArg in candidate.GetGenericArguments())
            {
                InspectTypeReferences(owningAssembly, ownerType, genericArg, forbiddenPrefixes, visited, violations);
            }
        }

        if (candidate.Assembly != owningAssembly)
        {
            string? assemblyName = candidate.Assembly.GetName().Name;
            foreach (string forbidden in forbiddenPrefixes)
            {
                if (MatchesPrefix(candidate.Namespace, forbidden) || MatchesPrefix(assemblyName, forbidden))
                {
                    violations.Add($"{ownerType.FullName} -> {candidate.FullName} ({assemblyName})");
                }
            }

            return;
        }

        InspectTypeReferences(owningAssembly, ownerType, candidate.BaseType, forbiddenPrefixes, visited, violations);

        foreach (Type iface in candidate.GetInterfaces())
        {
            InspectTypeReferences(owningAssembly, ownerType, iface, forbiddenPrefixes, visited, violations);
        }

        InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(candidate), forbiddenPrefixes, visited, violations);

        foreach (FieldInfo field in candidate.GetFields(AllDeclaredFlags))
        {
            InspectTypeReferences(owningAssembly, ownerType, field.FieldType, forbiddenPrefixes, visited, violations);
            InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(field), forbiddenPrefixes, visited, violations);
        }

        foreach (PropertyInfo property in candidate.GetProperties(AllDeclaredFlags))
        {
            InspectTypeReferences(owningAssembly, ownerType, property.PropertyType, forbiddenPrefixes, visited, violations);
            InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(property), forbiddenPrefixes, visited, violations);
            foreach (ParameterInfo indexParam in property.GetIndexParameters())
            {
                InspectParameter(owningAssembly, ownerType, indexParam, forbiddenPrefixes, visited, violations);
            }
        }

        foreach (EventInfo evt in candidate.GetEvents(AllDeclaredFlags))
        {
            InspectTypeReferences(owningAssembly, ownerType, evt.EventHandlerType, forbiddenPrefixes, visited, violations);
            InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(evt), forbiddenPrefixes, visited, violations);
        }

        foreach (ConstructorInfo ctor in candidate.GetConstructors(AllDeclaredFlags))
        {
            InspectMethodBase(owningAssembly, ownerType, ctor, forbiddenPrefixes, visited, violations);
        }

        foreach (MethodInfo method in candidate.GetMethods(AllDeclaredFlags))
        {
            InspectTypeReferences(owningAssembly, ownerType, method.ReturnType, forbiddenPrefixes, visited, violations);
            InspectParameter(owningAssembly, ownerType, method.ReturnParameter, forbiddenPrefixes, visited, violations);
            if (method.IsGenericMethodDefinition)
            {
                foreach (Type genericArg in method.GetGenericArguments())
                {
                    InspectTypeReferences(owningAssembly, ownerType, genericArg, forbiddenPrefixes, visited, violations);
                }
            }

            InspectMethodBase(owningAssembly, ownerType, method, forbiddenPrefixes, visited, violations);
        }
    }

    private static void InspectMethodBase(
        Assembly owningAssembly,
        Type ownerType,
        MethodBase methodBase,
        string[] forbiddenPrefixes,
        HashSet<Type> visited,
        HashSet<string> violations)
    {
        InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(methodBase), forbiddenPrefixes, visited, violations);

        foreach (ParameterInfo parameter in methodBase.GetParameters())
        {
            InspectParameter(owningAssembly, ownerType, parameter, forbiddenPrefixes, visited, violations);
        }

        MethodBody? body = null;
        try
        {
            body = methodBase.GetMethodBody();
        }
        catch (InvalidOperationException)
        {
            // Abstract or runtime-implemented methods may not expose an IL method body.
        }

        if (body is not null)
        {
            foreach (LocalVariableInfo local in body.LocalVariables)
            {
                InspectTypeReferences(owningAssembly, ownerType, local.LocalType, forbiddenPrefixes, visited, violations);
            }
        }
    }

    private static void InspectParameter(
        Assembly owningAssembly,
        Type ownerType,
        ParameterInfo parameter,
        string[] forbiddenPrefixes,
        HashSet<Type> visited,
        HashSet<string> violations)
    {
        InspectTypeReferences(owningAssembly, ownerType, parameter.ParameterType, forbiddenPrefixes, visited, violations);
        InspectCustomAttributes(owningAssembly, ownerType, CustomAttributeData.GetCustomAttributes(parameter), forbiddenPrefixes, visited, violations);
    }

    private static void InspectCustomAttributes(
        Assembly owningAssembly,
        Type ownerType,
        IList<CustomAttributeData> attributes,
        string[] forbiddenPrefixes,
        HashSet<Type> visited,
        HashSet<string> violations)
    {
        foreach (CustomAttributeData attribute in attributes)
        {
            InspectTypeReferences(owningAssembly, ownerType, attribute.AttributeType, forbiddenPrefixes, visited, violations);
            foreach (CustomAttributeTypedArgument ctorArg in attribute.ConstructorArguments)
            {
                InspectAttributeArgument(owningAssembly, ownerType, ctorArg, forbiddenPrefixes, visited, violations);
            }

            foreach (CustomAttributeNamedArgument namedArg in attribute.NamedArguments)
            {
                InspectAttributeArgument(owningAssembly, ownerType, namedArg.TypedValue, forbiddenPrefixes, visited, violations);
            }
        }
    }

    private static void InspectAttributeArgument(
        Assembly owningAssembly,
        Type ownerType,
        CustomAttributeTypedArgument argument,
        string[] forbiddenPrefixes,
        HashSet<Type> visited,
        HashSet<string> violations)
    {
        InspectTypeReferences(owningAssembly, ownerType, argument.ArgumentType, forbiddenPrefixes, visited, violations);
        if (argument.Value is Type typeValue)
        {
            InspectTypeReferences(owningAssembly, ownerType, typeValue, forbiddenPrefixes, visited, violations);
        }
        else if (argument.Value is IReadOnlyCollection<CustomAttributeTypedArgument> nestedArgs)
        {
            foreach (CustomAttributeTypedArgument nested in nestedArgs)
            {
                InspectAttributeArgument(owningAssembly, ownerType, nested, forbiddenPrefixes, visited, violations);
            }
        }
    }
}

