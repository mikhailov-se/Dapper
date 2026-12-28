using System.Data;
using System.Data.Common;
using System.Linq.Expressions;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace Dapper;

/// <summary>Cache the most recent projection for one mutable DTO type.</summary>
/// <remarks>
/// Match columns using Dapper's type map. A column is required for each public writable
/// property, exactly once. A database null assigns the property's default. Other values
/// use provider getters with no Dapper type handlers or constructor binding.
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

    /// <summary>
    /// Use standard typed getters such as GetInt64 when available. Enable only if
    /// the provider supports these getters for the selected columns. The default
    /// preserves GetFieldValue semantics, including provider-specific conversions.
    /// </summary>
    public bool UseTypedGetters { get; init; }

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

        var names = new string[reader.FieldCount];
        var properties = new PropertyInfo[names.Length];
        for (int i = 0; i < names.Length; i++)
        {
            string name = names[i] = reader.GetName(i);
            var property = typeMap.GetMember(name)?.Property;
            if (property is null || !remaining.Remove(property))
                throw new DataException($"Unmapped or duplicate column '{name}' for {typeof(T).Name}.");
            properties[i] = property;
        }

        var fill = RuntimeFeature.IsDynamicCodeSupported ? Emit(properties) : Interpret(properties);
        last = new Binding(typeMap, names, fill);
        return fill;
    }

    private static readonly MethodInfo IsDbNull = typeof(DbDataReader).GetMethod(nameof(DbDataReader.IsDBNull))!;
    private static readonly MethodInfo GetFieldValue = typeof(DbDataReader).GetMethod(nameof(DbDataReader.GetFieldValue))!;

    private MethodInfo Getter(Type type)
    {
        if (UseTypedGetters && !type.IsEnum)
        {
            var name = Type.GetTypeCode(type) switch
            {
                TypeCode.Boolean => nameof(DbDataReader.GetBoolean),
                TypeCode.Byte => nameof(DbDataReader.GetByte),
                TypeCode.Char => nameof(DbDataReader.GetChar),
                TypeCode.DateTime => nameof(DbDataReader.GetDateTime),
                TypeCode.Decimal => nameof(DbDataReader.GetDecimal),
                TypeCode.Double => nameof(DbDataReader.GetDouble),
                TypeCode.Int16 => nameof(DbDataReader.GetInt16),
                TypeCode.Int32 => nameof(DbDataReader.GetInt32),
                TypeCode.Int64 => nameof(DbDataReader.GetInt64),
                TypeCode.Single => nameof(DbDataReader.GetFloat),
                TypeCode.String => nameof(DbDataReader.GetString),
                _ when type == typeof(Guid) => nameof(DbDataReader.GetGuid),
                _ => null
            };
            if (name is not null) return typeof(DbDataReader).GetMethod(name)!;
        }
        return GetFieldValue.MakeGenericMethod(type);
    }

    private Action<DbDataReader, T> Emit(PropertyInfo[] properties)
    {
        var method = new DynamicMethod("FillPooledRow", typeof(void), [typeof(DbDataReader), typeof(T)],
            typeof(T).Module, skipVisibility: false);
        var il = method.GetILGenerator();
        for (int i = 0; i < properties.Length; i++)
        {
            var property = properties[i];
            var type = property.PropertyType;
            var underlying = Nullable.GetUnderlyingType(type);
            var read = il.DefineLabel();
            var assign = il.DefineLabel();

            // Keep the target on the stack. Both branches must call its setter,
            // even for SQL NULL, so values from the preceding row cannot survive.
            il.Emit(OpCodes.Ldarg_1);
            il.Emit(OpCodes.Ldarg_0);
            il.Emit(OpCodes.Ldc_I4, i);
            il.Emit(OpCodes.Callvirt, IsDbNull);
            il.Emit(OpCodes.Brfalse_S, read);
            if (type.IsValueType)
            {
                // DynamicMethod initializes locals to zero. This local is never written.
                il.Emit(OpCodes.Ldloc, il.DeclareLocal(type));
            }
            else
            {
                il.Emit(OpCodes.Ldnull);
            }
            il.Emit(OpCodes.Br_S, assign);

            il.MarkLabel(read);
            il.Emit(OpCodes.Ldarg_0);
            il.Emit(OpCodes.Ldc_I4, i);
            il.Emit(OpCodes.Callvirt, Getter(underlying ?? type));
            if (underlying is not null)
                il.Emit(OpCodes.Newobj, type.GetConstructor([underlying])!);

            il.MarkLabel(assign);
            il.Emit(OpCodes.Callvirt, property.SetMethod!);
        }
        il.Emit(OpCodes.Ret);
        return method.CreateDelegate<Action<DbDataReader, T>>();
    }

    private Action<DbDataReader, T> Interpret(PropertyInfo[] properties)
    {
        var source = Expression.Parameter(typeof(DbDataReader));
        var target = Expression.Parameter(typeof(T));
        var setters = new Expression[properties.Length];
        for (int i = 0; i < properties.Length; i++)
        {
            var property = properties[i];
            var type = property.PropertyType;
            var ordinal = Expression.Constant(i);
            var read = Expression.Call(source, Getter(Nullable.GetUnderlyingType(type) ?? type), ordinal);
            var value = Expression.Condition(Expression.Call(source, IsDbNull, ordinal),
                Expression.Default(type), Expression.Convert(read, type));
            setters[i] = Expression.Assign(Expression.Property(target, property), value);
        }

        return Expression.Lambda<Action<DbDataReader, T>>(Expression.Block(setters), source, target)
            .Compile(preferInterpretation: true);
    }
}
