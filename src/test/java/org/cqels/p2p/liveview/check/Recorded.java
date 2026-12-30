package org.cqels.p2p.liveview.check;

import org.cqels.p2p.liveview.LiveViewExporter.ExportHandle;
import org.eclipse.rdf4j.model.Statement;

import java.util.List;

/** Feeds the {@link ReferenceChecker} from an {@link ExportHandle}, using the revision the handle returns. */
public final class Recorded {

    private final ExportHandle handle;
    private final ReferenceChecker checker;

    public Recorded(ExportHandle handle, ReferenceChecker checker) {
        this.handle = handle;
        this.checker = checker;
    }

    public ExportHandle handle() {
        return handle;
    }

    public long insert(String obs, long t, List<Statement> statements) {
        long rev = handle.insert(obs, t, statements);
        checker.record(new ReferenceChecker.Op(handle.source(), handle.gen(), "INS", obs, rev, t, statements));
        return rev;
    }

    public long replace(String obs, long t, List<Statement> statements) {
        long rev = handle.replace(obs, t, statements);
        checker.record(new ReferenceChecker.Op(handle.source(), handle.gen(), "REP", obs, rev, t, statements));
        return rev;
    }

    public long withdraw(String obs) {
        long rev = handle.withdraw(obs);
        checker.record(new ReferenceChecker.Op(handle.source(), handle.gen(), "WDR", obs, rev, 0, List.of()));
        return rev;
    }

    public void frontier(long t) {
        handle.frontier(t);
        checker.record(new ReferenceChecker.Frontier(handle.source(), handle.rev(), t));
    }
}
