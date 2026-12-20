import Foundation

extension PublicationStorage {
    /// Positions are one-based row numbers in the logical primary key order.
    /// The owner and ordinal identify a row in an immutable physical table.
    struct AddressRuns: Codable {
        struct Run: Codable {
            let first: Int64
            var last: Int64
            let table: String
            let shift: Int64
            let offset: Int64
        }
        var runs: [Run] = []
        var count: Int64 { runs.last?.last ?? 0 }

        func address(at position: Int64, fallback: String) throws -> (String,Int64,Int64) {
            if runs.isEmpty { return (fallback,position,0) }
            var lower = 0, upper = runs.count
            while lower < upper {
                let middle = (lower+upper)/2
                if runs[middle].last < position { lower = middle+1 } else { upper = middle }
            }
            guard lower < runs.count, position >= runs[lower].first else { throw Failure.invalidStore }
            let run = runs[lower]
            return (run.table,position+run.offset,run.shift)
        }

        mutating func append(table: String, ordinal: Int64, shift: Int64) {
            let position = count+1
            let offset = ordinal-position
            if let last = runs.last, last.offset == offset, last.shift == shift, last.table == table {
                runs[runs.count-1].last = position
            } else {
                runs.append(Run(first:position,last:position,table:table,shift:shift,offset:offset))
            }
        }
    }
}
