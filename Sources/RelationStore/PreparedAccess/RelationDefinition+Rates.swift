extension RelationDefinition {
    /// Computes two cohort-standardized posterior rates in a bounded member population.
    /// Bind eligibility day, policy, start, end, half-life, prior strength, cohort
    /// mass, cohort size and minimum individual trials. A null identity signals
    /// invalid evidence. Missing cells contribute only the cohort prior.
    public func standardizedRates(
        through end: String, observations samples: Self,
        member: String, policy: String, day: String, cohort: String, allowed: [String],
        trials: String, primary: String, secondary: String, limit: Int
    ) throws -> Operation {
        _ = try checked(key + [end])
        let dimensions = [member,policy,day,cohort]
        let measures = [trials,primary,secondary]
        _ = try samples.checked(dimensions + measures)
        guard key.count == 1, limit > 0, (1...8).contains(allowed.count), Set(allowed).count == allowed.count, Set(dimensions) == Set(samples.key),
              optional.isDisjoint(with:key + [end]), samples.optional.isDisjoint(with:measures),
              samples.fields.filter({ measures.contains($0.column.0) }).allSatisfy({ $0.column.1 == .integer })
        else { throw Failure.invalidField }
        // Pivot a small declared cohort domain while streaming one member at
        // a time. Grouping the whole observation window would sort every row.
        let values = try allowed.map(Self.literal)
        // SQLite can materialize a list for IN and probe it for every cell.
        let permitted = values.map { "WHEN \($0) THEN 1" }.joined(separator: " ")
        let weight = "pow(2.0,(julianday(b.\(day))-julianday(s.last))/s.half)"
        let measuresByName = [("n",trials),("p",primary),("r",secondary)]
        let sums = values.enumerated().flatMap { index, value in
            measuresByName.flatMap { label, field -> [String] in
                let term = "b.\(cohort)=\(value)"
                return ["coalesce(sum(b.\(field)) FILTER (WHERE \(term)),0) AS \(label)\(index)",
                        "coalesce(sum(b.\(field)*\(weight)) FILTER (WHERE \(term)),0.0) AS \(label)v\(index)"]
            }
        }
        // A single pass over member totals produces one shared set of priors.
        let groups = values.indices.map { i in
            """
            CASE WHEN sum(nv\(i))>=s.mass AND sum(n\(i)>0)>=s.minimum THEN sum(nv\(i)) ELSE 0 END AS w\(i),
            sum(pv\(i))/sum(nv\(i)) AS p\(i),sum(rv\(i))/sum(nv\(i)) AS r\(i)
            """
        }.joined(separator:",")
        let total = values.indices.map { "w\($0)" }.joined(separator:"+")
        func sum(_ field: String, rate: Bool = false) -> String {
            values.indices.map { i in
                let term = rate
                    ? "(w\(i)/total)*(c.\(field)v\(i)+prior*g.\(field)\(i))/(c.nv\(i)+prior)"
                    : "c.\(field)\(i)"
                return "CASE WHEN w\(i)>0 THEN \(term) ELSE 0 END"
            }.joined(separator:"+")
        }
        return Operation("""
            WITH settings(active,scope,first,last,half,prior,mass,minimum,required) AS MATERIALIZED
              (VALUES(?,?,?,?,?,?,?,?,?)),
            cells AS MATERIALIZED (
              SELECT a.\(key[0]) AS subject,\(sums.joined(separator:",")),
                min(CASE b.\(cohort) \(permitted) ELSE 0 END AND date(b.\(day)) IS b.\(day)
                    AND typeof(b.\(trials))='integer' AND typeof(b.\(primary))='integer'
                    AND typeof(b.\(secondary))='integer' AND b.\(trials)<=9007199254740991
                    AND b.\(primary) BETWEEN 0 AND b.\(trials)
                    AND b.\(secondary) BETWEEN 0 AND b.\(trials)) AS valid
              FROM main.\(name) a CROSS JOIN settings s CROSS JOIN main.\(samples.name) b
              WHERE a.\(end)>=s.active AND a.\(key[0])=b.\(member) AND b.\(policy)=s.scope
                AND b.\(day) BETWEEN s.first AND s.last
              GROUP BY a.\(key[0])
            ), population AS MATERIALIZED (
              SELECT s.prior,s.required,min(valid) AS valid,\(groups)
              FROM settings s CROSS JOIN cells
            ), scores AS (
              SELECT c.subject AS identity,\(sum("n")) AS trials,\(sum("p")) AS successes,
                \(sum("r")) AS secondary,\(sum("p",rate:true)) AS score,
                \(sum("r",rate:true)) AS tie,\(sum("nv")) AS volume,g.required
              FROM (SELECT *,\(total) AS total FROM population) g CROSS JOIN cells c
              WHERE g.valid=1 AND g.total>0
            )
            SELECT identity,trials,successes,secondary,score FROM (
              SELECT identity,trials,successes,secondary,score,tie,volume FROM scores WHERE trials>=required
              UNION ALL SELECT NULL,0,0,0,0,0,0 FROM population WHERE valid=0
            ) ORDER BY score DESC,tie DESC,volume DESC,identity LIMIT \(limit)
            """)
    }
}
