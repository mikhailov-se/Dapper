using System.Data;
using System.Data.Common;
using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Dapper.Benchmarks.Pr10;

/// <summary>Cache the most recent projection for one mutable DTO type.</summary>
/// <remarks>
/// Match columns using Dapper's type map. A column is required for each public writable
/// property, exactly once. A database null assigns the property's default. Other values
/// use the provider's GetFieldValue with no Dapper type handlers or constructor binding.
/// Recreate this map when changing name matching options.
/// </remarks>
public sealed class PooledRowMap<T> where T : class
{
    private sealed record Binding(SqlMapper.ITypeMap TypeMap, string[] Names, Action<DbDataReader, T> Fill)
    {
        public bool Matches(DbDataReader reader, SqlMapper.ITypeMap typeMap)
        {
            if (typeMap != TypeMap || reader.FieldCount != Names.Length) return false;
            for (int i = 0; i < Names.Length; i++)
                if (reader.GetName(i) != Names[i]) return false;
            return true;
        }
    }

    private volatile Binding? last;

    internal Action<DbDataReader, T> Bind(DbDataReader reader)
    {
        var typeMap = SqlMapper.GetTypeMap(typeof(T));
        var binding = last;
        if (binding is not null && binding.Matches(reader, typeMap)) return binding.Fill;

        var remaining = typeof(T).GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Where(p => p.SetMethod is { IsPublic: true } && p.GetIndexParameters().Length == 0
                && !p.SetMethod.ReturnParameter.GetRequiredCustomModifiers().Contains(typeof(IsExternalInit)))
            .ToHashSet();
        if (reader.FieldCount != remaining.Count)
            throw new DataException($"Expected {remaining.Count} columns for {typeof(T).Name}.");

        var source = Expression.Parameter(typeof(DbDataReader));
        var target = Expression.Parameter(typeof(T));
        var names = new string[reader.FieldCount];
        var setters = new Expression[names.Length];
        for (int i = 0; i < names.Length; i++)
        {
            string name = names[i] = reader.GetName(i);
            var property = typeMap.GetMember(name)?.Property;
            if (property is null || !remaining.Remove(property))
                throw new DataException($"Unmapped or duplicate column '{name}' for {typeof(T).Name}.");

            var type = property.PropertyType;
            var ordinal = Expression.Constant(i);
            var read = Expression.Call(source, nameof(DbDataReader.GetFieldValue),
                [Nullable.GetUnderlyingType(type) ?? type], ordinal);
            var value = Expression.Condition(
                Expression.Call(source, nameof(DbDataReader.IsDBNull), null, ordinal),
                Expression.Default(type), Expression.Convert(read, type));
            setters[i] = Expression.Assign(Expression.Property(target, property), value);
        }

        var fill = Expression.Lambda<Action<DbDataReader, T>>(Expression.Block(setters), source, target).Compile();
        last = new Binding(typeMap, names, fill);
        return fill;
    }
}
