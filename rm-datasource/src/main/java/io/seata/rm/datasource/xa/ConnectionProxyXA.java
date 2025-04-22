/*
 *  Copyright 1999-2019 Seata.io Group.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */
package io.seata.rm.datasource.xa;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.PooledConnection;
import javax.sql.XAConnection;
import javax.transaction.xa.XAException;
import javax.transaction.xa.XAResource;

import io.seata.common.DefaultValues;
import io.seata.common.util.StringUtils;
import io.seata.config.ConfigurationFactory;
import io.seata.core.constants.DBType;
import io.seata.core.exception.TransactionException;
import io.seata.core.model.BranchStatus;
import io.seata.core.model.BranchType;
import io.seata.rm.BaseDataSourceResource;
import io.seata.rm.DefaultResourceManager;
import io.seata.rm.datasource.util.SeataXAResource;
import io.seata.sqlparser.util.JdbcConstants;
import org.apache.commons.lang3.tuple.Pair;
import org.postgresql.jdbc.PgConnection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static io.seata.common.ConfigurationKeys.*;

/**
 * Connection proxy for XA mode.
 *
 * @author sharajava
 */
public class ConnectionProxyXA extends AbstractConnectionProxyXA implements Holdable {

    private static final Logger LOGGER = LoggerFactory.getLogger(ConnectionProxyXA.class);

    private static final int BRANCH_EXECUTION_TIMEOUT = ConfigurationFactory.getInstance().getInt(XA_BRANCH_EXECUTION_TIMEOUT,
            DefaultValues.DEFAULT_XA_BRANCH_EXECUTION_TIMEOUT);

    private static final int DUMMY_TABLE_SIZE = ConfigurationFactory.getInstance().getInt(SONATA_DUMMY_TABLE_SIZE,
            DefaultValues.DEFAULT_SONATA_DUMMY_TABLE_SIZE);

    private static final int MYSQL_UPDATE_RETRY_LIMIT = ConfigurationFactory.getInstance().getInt(SONATA_MYSQL_UPDATE_RETRY_LIMIT,
            DefaultValues.DEFAULT_SONATA_MYSQL_UPDATE_RETRY_LIMIT);

    private static final String MYSQL_DUMMY_TABLE = ConfigurationFactory.getInstance().getConfig(SONATA_MYSQL_DUMMY_TABLE,
            DefaultValues.DEFAULT_SONATA_MYSQL_DUMMY_TABLE);

    private static final String PG_DUMMY_TABLE = ConfigurationFactory.getInstance().getConfig(SONATA_PG_DUMMY_TABLE,
            DefaultValues.DEFAULT_SONATA_PG_DUMMY_TABLE);

    private static final int PG_HELPER_BATCH_SIZE = ConfigurationFactory.getInstance().getInt(SONATA_PG_HELPER_BATCH_SIZE,
            DefaultValues.DEFAULT_SONATA_PG_HELPER_BATCH_SIZE);

    private static final ConcurrentSkipListSet<Integer> MYSQL_ACTIVE_DUMMY_KEYS = new ConcurrentSkipListSet<>();
    private static final ConcurrentMap<XAXid, Integer> MYSQL_XID_TO_DUMMY_KEY = new ConcurrentHashMap<>();

    private static final ConcurrentLinkedQueue<Pair<Integer, Integer>> PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS = new ConcurrentLinkedQueue<>();
    private static final ConcurrentSkipListSet<Integer> PG_ACTIVE_DUMMY_KEYS = new ConcurrentSkipListSet<>();
    private static final ConcurrentMap<XAXid, Integer> PG_XID_TO_DUMMY_KEY = new ConcurrentHashMap<>();
    private static final ConcurrentMap<XAXid, Integer> PG_XID_TO_HELPER_ID = new ConcurrentHashMap<>();
    private static final ConcurrentMap<Integer, AtomicInteger> PG_HELPER_ID_REF_COUNT = new ConcurrentHashMap<>();

    private volatile boolean currentAutoCommitStatus = true;

    private volatile XAXid xaBranchXid;

    private volatile boolean xaActive = false;

    private volatile boolean kept = false;

    private volatile boolean rollBacked = false;

    private volatile Long branchRegisterTime = null;

    private volatile Long prepareTime = null;

    private static final Integer TIMEOUT = Math.max(BRANCH_EXECUTION_TIMEOUT, DefaultValues.DEFAULT_GLOBAL_TRANSACTION_TIMEOUT);

    private boolean shouldBeHeld = false;



    static class BranchAlreadyTerminatedException extends SQLException {
        public BranchAlreadyTerminatedException(String msg) {
            super(msg);
        }
    }

    static public class SonataPgDummyWriteException extends Exception {

        public SonataPgDummyWriteException(String msg, Exception e) {
            super(msg, e);
        }
    }

    /**
     * Constructor of Connection Proxy for XA mode.
     *
     * @param originalConnection Normal Connection from the original DataSource.
     * @param xaConnection XA Connection based on physical connection of the normal Connection above.
     * @param resource The corresponding Resource(DataSource proxy) from which the connections was created.
     * @param xid Seata global transaction xid.
     */
    public ConnectionProxyXA(Connection originalConnection, XAConnection xaConnection, BaseDataSourceResource resource,
        String xid) {
        super(originalConnection, xaConnection, resource, xid);
        this.shouldBeHeld = resource.isShouldBeHeld();
    }

    public void init() {
        try {
            this.xaResource = xaConnection.getXAResource();
            this.currentAutoCommitStatus = this.originalConnection.getAutoCommit();
            if (!currentAutoCommitStatus) {
                throw new IllegalStateException("Connection[autocommit=false] as default is NOT supported");
            }
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

    }

    private void keepIfNecessary() {
        if (shouldBeHeld()) {
            resource.hold(xaBranchXid.toString(), this);
        }
    }

    private void releaseIfNecessary() {
        if (shouldBeHeld()) {
            if (this.xaBranchXid != null) {
                String xaBranchXid = this.xaBranchXid.toString();
                if (isHeld()) {
                    resource.release(xaBranchXid, this);
                }
            }
        }
    }

    /**
     * XA commit
     * @param xid global transaction xid
     * @param branchId transaction branch id
     * @param applicationData application data
     * @throws SQLException SQLException
     */
    public synchronized void xaCommit(String xid, long branchId, String applicationData) throws XAException {
        XAXid xaXid = XAXidBuilder.build(xid, branchId);

        // additional CC for commit ordering.
        if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
            releaseHelperTxn(xaXid);
        }

        xaResource.commit(xaXid, false);

        if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
            forgetPgDummyKey(xaXid);
        } else {
            forgetMysqlDummyKey(xaXid);
        }

        releaseIfNecessary();
    }

    /**
     * XA rollback
     * @param xid global transaction xid
     * @param branchId transaction branch id
     * @param applicationData application data
     */
    public synchronized void xaRollback(String xid, long branchId, String applicationData) throws XAException {
        XAXid xaXid = XAXidBuilder.build(xid, branchId);
        xaRollback(xaXid);
    }

    /**
     * XA rollback
     * @param xaXid xaXid
     * @throws XAException XAException
     */
    public void xaRollback(XAXid xaXid) throws XAException {
        // additional CC for commit ordering.
        if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
            boolean helperReleased = releaseHelperTxn(xaXid);

            xaResource.rollback(xaXid);

            if (!helperReleased) {
                // If we check helper txn ID earlier than RM saving the ID, and rolling back after RM preparing the
                // branch, then the helper txn would be dangling. Since at this point we've successfully rolled back the
                // branch, the helper txn must have ID saved (if there is any) and prepared, so we try again.
                //
                // Note that, the 2nd try does not always roll back a helper txn. E.g., branch rollback caused by user
                // exceptions, branch prepare is not called at all and there is no helper txn to roll back.

                releaseHelperTxn(xaXid);
            }
            forgetPgDummyKey(xaXid);
        } else {
            xaResource.rollback(xaXid);
            forgetMysqlDummyKey(xaXid);
        }

        releaseIfNecessary();
    }

    private boolean releaseHelperTxn(XAXid xid) throws XAException {
        Integer helperTxnId = PG_XID_TO_HELPER_ID.remove(xid);

        if (helperTxnId == null) {
            // Possible if TM initiated a rollback, and RM is yet to prepare the branch
            return false;
        }

        AtomicInteger counter = PG_HELPER_ID_REF_COUNT.get(helperTxnId);
        if (counter == null) {
            throw new RuntimeException("Reference counter for helper txn (" + helperTxnId + ") not found");
        }

        int currentUsage = counter.decrementAndGet();
        if (currentUsage == 0) {
            PG_HELPER_ID_REF_COUNT.remove(helperTxnId);
            try (Statement stmt = originalConnection.createStatement()) {  // do not use wrapped xa stmt
                stmt.executeUpdate("rollback prepared '" + helperTxnId + "'");
            } catch (SQLException e) {
                // TODO: when tested that this doesn't happen, remove the if block (and server's handling of XA_RETRY)
                if ("42704".equals(e.getSQLState())) {
                    LOGGER.error("Helper txn ({}) not prepared; should be possible with helper sharing", helperTxnId);
                    // This is caused by TM actively rolling back the branch while the branch is preparing. We return an
                    // XAException to notify TM to try again later.
                    XAException xe = new XAException("Helper txn (" + helperTxnId + ") not yet prepared, try again");
                    xe.errorCode = XAException.XA_RETRY;
                    throw xe;
                }

                LOGGER.error("Unexpected SQLException while rolling back helper txn: {}", e.getMessage());
                throw new RuntimeException(e);
            }
        }

        return true;
    }

    private void forgetMysqlDummyKey(XAXid xid) {
        Integer prev = MYSQL_XID_TO_DUMMY_KEY.remove(xid);
        if (prev == null) {
            // Possible if TM initiated a rollback, and RM is yet to prepare the branch
            return;
        }

        boolean recorded = MYSQL_ACTIVE_DUMMY_KEYS.remove(prev);
        if (!recorded) {
            throw new RuntimeException(String.format(
                    "Dummy key (%d) mapped to global txn branch (%s) not found in active dummy key set",
                    prev,
                    xid));
        }
    }

    @Override
    public void setAutoCommit(boolean autoCommit) throws SQLException {
        if (currentAutoCommitStatus == autoCommit) {
            return;
        }
        if (autoCommit) {
            // According to JDBC spec:
            // If this method is called during a transaction and the
            // auto-commit mode is changed, the transaction is committed.
            if (xaActive) {
                commit();
            }
        } else {
            if (xaActive) {
                throw new SQLException("should NEVER happen: setAutoCommit from true to false while xa branch is active");
            }
            // Start a XA branch
            long branchId;
            try {
                // 1. register branch to TC then get the branch message
                branchRegisterTime = System.currentTimeMillis();
                branchId = DefaultResourceManager.get().branchRegister(BranchType.XA, resource.getResourceId(), null, xid, null,
                        null);
            } catch (TransactionException te) {
                cleanXABranchContext();
                throw new SQLException("failed to register xa branch " + xid + " since " + te.getCode() + ":" + te.getMessage(), te);
            }
            // 2. build XA-Xid with xid and branchId
            this.xaBranchXid = XAXidBuilder.build(xid, branchId);
            // Keep the Connection if necessary
            keepIfNecessary();
            try {
                start();
            } catch (XAException e) {
                cleanXABranchContext();
                throw new SQLException("failed to start xa branch " + xid + " since " + e.getMessage(), e);
            }
            // 4. XA is active
            this.xaActive = true;

        }

        currentAutoCommitStatus = autoCommit;
    }

    @Override
    public boolean getAutoCommit() throws SQLException {
        return currentAutoCommitStatus;
    }

    @Override
    public synchronized void commit() throws SQLException {
        if (currentAutoCommitStatus) {
            // Ignore the committing on an autocommit session.
            return;
        }
        if (!xaActive || this.xaBranchXid == null) {
            throw new SQLException("should NOT commit on an inactive session", SQLSTATE_XA_NOT_END);
        }

        /*
          additional CC for commit ordering.
         */

        // For MySQL, we add a dummy write; for PostgreSQL, we add a helper txn + a dummy write. Then, original prepare
        // logic resumes.
        try {
            if (DBType.MYSQL.name().equalsIgnoreCase(resource.getDbType())) {
                int key = getMysqlDummyKey(xaBranchXid);
                int value = ThreadLocalRandom.current().nextInt();

                try (Statement stmt = createStatement()) {
                    int retry = 0;
                    int affected = 0;
                    // Note: affected=1 for insert; =2 for update; =0 for update but value unchanged
                    while (affected == 0) {
                        affected = stmt.executeUpdate(
                                "insert into `" + MYSQL_DUMMY_TABLE + "` (`key`, value) values (" + key + "," + value +
                                        ") on duplicate key update value=" + value);
                        retry++;
                        if (retry > MYSQL_UPDATE_RETRY_LIMIT) {
                            LOGGER.warn(
                                    "MySQL random dummy writes generated conflict with existing rows in {} consecutive attempts! This is super unlikely to occur, please investigate.",
                                    retry);
                        }
                    }
                }
            } else if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
                int key = getPgDummyKey(xaBranchXid);
                int value = ThreadLocalRandom.current().nextInt();

                try (Statement stmt = createStatement()) {
                    // Unlike MySQL, PostgreSQL does not distinguish matched but value-unchanged rows.
                    int affected;
                    try {
                        affected = stmt.executeUpdate(
                                "insert into \"" + PG_DUMMY_TABLE + "\" (key, value) values (" + key + "," + value +
                                        ") on conflict (key) do update set value=" + value);
                    } catch (SQLException e) {
                        if ("40001".equals(e.getSQLState())) {
                            throw new SonataPgDummyWriteException(
                                    "PostgreSQL dummy write of global txn branch (" + xaBranchXid +
                                            ") failed due to serialization failure", e);
                        }

                        LOGGER.error("Unexpected SQLException while PG dummy write: {}", e.getMessage());
                        throw e;
                    }
                    if (affected != 1) {
                        // We don't know why this would happen (though programmatically possible) so we do not handle it.
                        throw new RuntimeException(String.format(
                                "PostgreSQL dummy write affected %d row(s), which should be 1 instead",
                                affected));
                    }
                }
            }

            // XA End: Success
            long now = System.currentTimeMillis();
            try {
                end(XAResource.TMSUCCESS);
                checkTimeout(now);
            } catch (BranchAlreadyTerminatedException e) {
                // This happens when: branch is ended and yet-to-prepare & TM tries to abort branch but finds no XID
                // (because it's not prepared). We suppress it and continue to prepare this branch because TM will retry
                // rollback.
                // Alternative, we might want to report branch failure, but for unknown reason, this report seems to
                // have low priority at TM compared with rollback retry, so this branch (and the global txn) cannot make
                // progress.
                LOGGER.warn(e.getMessage());
            }
            setPrepareTime(now);
            xaResource.prepare(xaBranchXid);
        } catch (XAException | SonataPgDummyWriteException xe) {
            if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
                PgConnection pgConn = originalConnection.unwrap(PgConnection.class);
                pgConn.rollback();
                pgConn.setAutoCommit(true);  // to be consistent with originalConnection

                try {
                    releaseHelperTxn(xaBranchXid);
                } catch (XAException ignored) {
                    // On the RM side, a missing prepared helper txn is only caused by TM-initiated rollback. No action
                    // needed.
                }
                forgetPgDummyKey(xaBranchXid);
            } else {
                forgetMysqlDummyKey(xaBranchXid);
            }

            // Branch Report to TC: Failed
            reportStatusToTC(BranchStatus.PhaseOne_Failed);
            throw new SQLException(
                "Failed to end(TMSUCCESS)/prepare xa branch on " + xid + "-" + xaBranchXid.getBranchId() + " since " + xe
                    .getMessage(), xe);
        } finally {
            cleanXABranchContext();
        }
    }

    @Override
    public void rollback() throws SQLException {
        if (currentAutoCommitStatus) {
            // Ignore the committing on an autocommit session.
            return;
        }
        if (!xaActive || this.xaBranchXid == null) {
            throw new SQLException("should NOT rollback on an inactive session");
        }
        try {
            if (!rollBacked) {
                // XA End: Fail
                try {
                    xaResource.end(this.xaBranchXid, XAResource.TMFAIL);
                } catch (XAException e) {
                    // In MySQL, deadlock would automatically "roll back" branch txn, triggering error 1614. Still, we
                    // are able to call "XA ROLLBACK xid". So we just mask this exception for this particular case.
                    if (!DBType.MYSQL.name().equalsIgnoreCase(resource.getDbType()) || e.errorCode == 1614) {
                        throw e;
                    }
                }
                xaRollback(xaBranchXid);
            }
            // Branch Report to TC
            reportStatusToTC(BranchStatus.PhaseOne_Failed);
            LOGGER.info("{} was rollbacked", xaBranchXid);
        } catch (XAException xe) {
            throw new SQLException("Failed to end(TMFAIL) xa branch on " + xid + "-" + xaBranchXid.getBranchId()
                + " since " + xe.getMessage(), xe);
        } finally {
            cleanXABranchContext();
        }
    }

    private synchronized void start() throws XAException, SQLException {
        // 3. XA Start
        if (JdbcConstants.ORACLE.equals(resource.getDbType())) {
            xaResource.start(this.xaBranchXid, SeataXAResource.ORATRANSLOOSE);
        } else {
            xaResource.start(this.xaBranchXid, XAResource.TMNOFLAGS);
        }

        try {
            termination();
        } catch (SQLException e) {
            // the framework layer does not actively call ROLLBACK when setAutoCommit throws an SQL exception
            xaResource.end(this.xaBranchXid, XAResource.TMFAIL);
            xaRollback(xaBranchXid);
            // Branch Report to TC: Failed
            reportStatusToTC(BranchStatus.PhaseOne_Failed);
            throw  e;
        }
    }

    private synchronized void end(int flags) throws XAException, SQLException {
        xaResource.end(xaBranchXid, flags);
        termination();
    }

    private void cleanXABranchContext() {
        branchRegisterTime = null;
        prepareTime = null;
        xaActive = false;
        if (!isHeld()) {
            xaBranchXid = null;
        }
    }

    private void checkTimeout(Long now) throws XAException {
        if (now - branchRegisterTime > TIMEOUT) {
            xaRollback(xaBranchXid);
            throw new XAException("XA branch timeout error");
        }
    }

    @Override
    public synchronized void close() throws SQLException {
        rollBacked = false;
        if (isHeld() && shouldBeHeld()) {
            // if kept by a keeper, just hold the connection.
            return;
        }
        cleanXABranchContext();
        originalConnection.close();
    }

    protected synchronized void closeForce() throws SQLException {
        Connection physicalConn = getWrappedConnection();
        if (physicalConn instanceof PooledConnection) {
            physicalConn = ((PooledConnection) physicalConn).getConnection();
        }
        // Force close the physical connection
        physicalConn.close();
        rollBacked = false;
        cleanXABranchContext();
        originalConnection.close();
        releaseIfNecessary();
    }

    @Override
    public void setHeld(boolean kept) {
        this.kept = kept;
    }

    @Override
    public boolean isHeld() {
        return kept;
    }

    @Override
    public boolean shouldBeHeld() {
        return shouldBeHeld || StringUtils.isBlank(resource.getDbType());
    }

    public Long getPrepareTime() {
        return prepareTime;
    }

    private void setPrepareTime(Long prepareTime) {
        this.prepareTime = prepareTime;
    }

    private void termination() throws SQLException {
        termination(this.xaBranchXid.toString());
    }

    private void termination(String xaBranchXid) throws SQLException {
        // if it is not empty, the resource will hang and need to be terminated early
        BranchStatus branchStatus = BaseDataSourceResource.getBranchStatus(xaBranchXid);
        if (branchStatus != null) {
            releaseIfNecessary();
            throw new BranchAlreadyTerminatedException("failed xa branch " + xaBranchXid
                    + " the global transaction has finish, branch status: " + branchStatus.getCode());
        }
    }

    /**
     * Report branch status to TC
     *
     * @param status branch status
     */
    private void reportStatusToTC(BranchStatus status) {
        try {
            DefaultResourceManager.get().branchReport(BranchType.XA, xid, xaBranchXid.getBranchId(),
                    status, null);
        } catch (TransactionException te) {
            LOGGER.warn("Failed to report XA branch {} on {}-{} since {}:{}",
                    status, xid, xaBranchXid.getBranchId(), te.getCode(), te.getMessage());
        }
    }

    private int getMysqlDummyKey(XAXid xid) {
        while (true) {
            int key = ThreadLocalRandom.current().nextInt(DUMMY_TABLE_SIZE);
            if (MYSQL_ACTIVE_DUMMY_KEYS.add(key)) {
                Integer prev = MYSQL_XID_TO_DUMMY_KEY.putIfAbsent(xid, key);
                if (prev != null) {
                    MYSQL_ACTIVE_DUMMY_KEYS.remove(key);
                    // We don't know why this would happen (though programmatically possible) so we do not handle it.
                    throw new RuntimeException(String.format(
                            "Global txn branch (%s) already associated with dummy key (%d)",
                            xid,
                            prev));
                }
                return key;
            }
        }
    }

    private int getPgDummyKey(XAXid xid) throws SQLException {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        Pair<Integer, Integer> keyAndHelperId = PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS.poll();
        while (keyAndHelperId == null) {
            synchronized (PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS) {
                if (!PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS.isEmpty()) {
                    keyAndHelperId = PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS.poll();
                    continue;
                }

                // Inside this if block, reserved set is empty and only current thread is making a new one, so new keys
                // won't be added to active set, thus the following contains() test is safe.

                HashSet<Integer> newBatch = new HashSet<>();
                while (newBatch.size() < PG_HELPER_BATCH_SIZE) {
                    int newKey = random.nextInt(DUMMY_TABLE_SIZE);
                    if (!PG_ACTIVE_DUMMY_KEYS.contains(newKey)) {
                        newBatch.add(newKey);
                    }
                }

                // We should initiate the new helper inside the synchronized block, to guarantee that helper is prepared
                // prior to all corresponding original transactions.

                int helperTxnId;
                AtomicInteger counter = new AtomicInteger(PG_HELPER_BATCH_SIZE);
                while (true) {
                    helperTxnId = random.nextInt();
                    AtomicInteger prevCounter = PG_HELPER_ID_REF_COUNT.put(helperTxnId, counter);
                    if (prevCounter == null) {
                        break;
                    }
                }

                try (Connection helperConn = resource.getPgHelperConnection()) {
                    helperConn.setAutoCommit(false);

                    try (Statement helperStmt = helperConn.createStatement()) {
                        for (Integer dummyKey: newBatch) {
                            try (ResultSet rs = helperStmt.executeQuery(
                                    "select count(*) from \"" + PG_DUMMY_TABLE + "\" where key=" + dummyKey)) {
                                if (rs.next()) {
                                    rs.getInt(1); // to make sure read is executed in the DB
                                }
                            }
                        }

                        int ret = helperStmt.executeUpdate("prepare transaction '" + helperTxnId + "'");
                        if (ret != 0) {
                            throw new RuntimeException(String.format(
                                    "PostgreSQL txn prepare returned %d, which should be 0 instead",
                                    ret));
                        }
                    }
                }

                // Mark them all active
                PG_ACTIVE_DUMMY_KEYS.addAll(newBatch);

                // Make them visible in random order
                List<Integer> asList = new ArrayList<>(newBatch);
                Collections.shuffle(asList);
                int firstKey = asList.remove(0);  // take one for ourselves to avoid loop again
                for (int otherKey : asList) {
                    PG_RESERVED_DUMMY_KEYS_AND_HELPER_IDS.add(Pair.of(otherKey, helperTxnId));
                }

                keyAndHelperId = Pair.of(firstKey, helperTxnId);
            }
        }

        // associate xid with dummy key
        Integer prevDummy = PG_XID_TO_DUMMY_KEY.putIfAbsent(xid, keyAndHelperId.getLeft());
        if (prevDummy != null) {
            throw new RuntimeException(
                    String.format("Global txn branch (%s) already associated with dummy key (%d)",
                            xid,
                            prevDummy));
        }

        // associate xid with helper id
        Integer prevHelper = PG_XID_TO_HELPER_ID.putIfAbsent(xid, keyAndHelperId.getRight());
        if (prevHelper != null) {
            throw new RuntimeException(String.format("Global txn branch (%s) already associated with helper txn ID (%d)",
                    xid,
                    prevHelper));
        }

        return keyAndHelperId.getLeft();
    }

    private void forgetPgDummyKey(XAXid xid) {
        Integer prev = PG_XID_TO_DUMMY_KEY.remove(xid);
        if (prev == null) {
            // Possible if TM initiated a rollback, and RM is yet to prepare the branch
            return;
        }

        boolean recorded = PG_ACTIVE_DUMMY_KEYS.remove(prev);
        if (!recorded) {
            throw new RuntimeException(String.format(
                    "Dummy key (%d) mapped to global txn branch (%s) not found in active dummy key set",
                    prev,
                    xid));
        }
    }

    // This should be hooked inside some AutoCloseable class, but for now we expose it and manually call when benchmark
    // ends.
    public static void releaseAllHelpers(Connection conn) throws SQLException {
        for (int helperTxnId : PG_HELPER_ID_REF_COUNT.keySet()) {
            try (Statement stmt = conn.createStatement()) {
                stmt.executeUpdate("rollback prepared '" + helperTxnId + "'");
            }
        }
    }
}
