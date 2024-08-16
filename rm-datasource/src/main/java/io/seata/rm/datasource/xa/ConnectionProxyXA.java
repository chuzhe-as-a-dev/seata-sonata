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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ThreadLocalRandom;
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

    private static final String MYSQL_DUMMY_TABLE = ConfigurationFactory.getInstance().getConfig(SONATA_MYSQL_DUMMY_TABLE,
            DefaultValues.DEFAULT_SONATA_MYSQL_DUMMY_TABLE);

    private static final String PG_DUMMY_TABLE = ConfigurationFactory.getInstance().getConfig(SONATA_PG_DUMMY_TABLE,
            DefaultValues.DEFAULT_SONATA_PG_DUMMY_TABLE);

    private volatile boolean currentAutoCommitStatus = true;

    private volatile XAXid xaBranchXid;

    private volatile boolean xaActive = false;

    private volatile boolean kept = false;

    private volatile boolean rollBacked = false;

    private volatile Long branchRegisterTime = null;

    private volatile Long prepareTime = null;

    private static final Integer TIMEOUT = Math.max(BRANCH_EXECUTION_TIMEOUT, DefaultValues.DEFAULT_GLOBAL_TRANSACTION_TIMEOUT);

    private boolean shouldBeHeld = false;

    private static final ConcurrentSkipListSet<Integer> ACTIVE_DUMMY_KEYS = new ConcurrentSkipListSet<>();
    private static final ConcurrentMap<XAXid, Integer> ACTIVE_DUMMY_KEY_MAPPING = new ConcurrentHashMap<>();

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
            rollbackHelperTxn(xaXid);
        }

        xaResource.commit(xaXid, false);

        forgetDummyKey(xaXid);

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
            boolean helperRolledBack = rollbackHelperTxn(xaXid);

            xaResource.rollback(xaXid);

            if (!helperRolledBack) {
                // If we check helper txn ID earlier than RM saving the ID, and rolling back after RM preparing the
                // branch, then the helper txn would be dangling. Since at this point we've successfully rolled back the
                // branch, the helper txn must have ID saved (if there is any) and prepared, so we try again.
                //
                // Note that, the 2nd try does not always roll back a helper txn. E.g., branch rollback caused by user
                // exceptions, branch prepare is not called at all and there is no helper txn to roll back.

                rollbackHelperTxn(xaXid);
            }
        } else {
            xaResource.rollback(xaXid);
        }

        forgetDummyKey(xaXid);

        releaseIfNecessary();
    }

    private boolean rollbackHelperTxn(XAXid xaXid) throws XAException {
        Integer helperTxnId = resource.getHelperTxnId(xaXid);

        if (helperTxnId == null) {
            // Possible if TM initiated a rollback, and RM is yet to prepare the branch
            return false;
        }

        // Might be called during prepare; need to set autocommit
        try {
            originalConnection.setAutoCommit(true);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }

        try (Statement stmt = originalConnection.createStatement()) {  // do not use wrapped xa stmt
            int ret = stmt.executeUpdate("rollback prepared '" + helperTxnId + "'");
            if (ret != 0) {
                throw new RuntimeException(String.format(
                        "PostgreSQL txn rollback returned %d, which should be 0 instead",
                        ret));
            }
        } catch (SQLException e) {
            if ("42704".equals(e.getSQLState())) {
                LOGGER.warn("Helper txn ({}) not prepared", helperTxnId);
                // This is caused by TM actively rolling back the branch while the branch is preparing. We return an
                // XAException to notify TM to try again later.
                XAException xe = new XAException("Helper txn (" + helperTxnId + ") not yet prepared, try again");
                xe.errorCode = XAException.XA_RETRY;
                throw xe;
            }

            LOGGER.error("Unexpected SQLException while rolling back helper txn: {}", e.getMessage());
            resource.forgetHelperTxnId(xaXid);  // forget after actually rolling back!
            throw new RuntimeException(e);
        }

        resource.forgetHelperTxnId(xaXid);  // forget after actually rolling back!
        return true;
    }

    private void forgetDummyKey(XAXid xid) {
        Integer prev = ACTIVE_DUMMY_KEY_MAPPING.remove(xid);
        if (prev == null) {
            // Possible if TM initiated a rollback, and RM is yet to prepare the branch
            return;
        }

        boolean recorded = ACTIVE_DUMMY_KEYS.remove(prev);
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

        // Get a unique dummy key (to avoid blocking at dummy writes) and a random dummy value
        ThreadLocalRandom random = ThreadLocalRandom.current();
        int key;
        while (true) {
            key = Math.floorMod(random.nextInt(), DUMMY_TABLE_SIZE);
            if (ACTIVE_DUMMY_KEYS.add(key)) {
                Integer prev = ACTIVE_DUMMY_KEY_MAPPING.putIfAbsent(xaBranchXid, key);
                if (prev != null) {
                    ACTIVE_DUMMY_KEYS.remove(key);
                    // We don't know why this would happen (though programmatically possible) so we do not handle it.
                    throw new RuntimeException(
                            String.format("Global txn branch (%s) already associated with dummy key (%d)",
                                    xaBranchXid,
                                    prev));
                }
                break;
            }
        }
        int value = random.nextInt();

        // For MySQL, we add a dummy write; for PostgreSQL, we add a helper txn + a dummy write. Then, original prepare
        // logic resumes.
        try {
            if (DBType.MYSQL.name().equalsIgnoreCase(resource.getDbType())) {
                try (Statement stmt = createStatement()) {
                    int retry = 0;
                    int affected = 0;
                    // Note: affected=1 for insert; =2 for update; =0 for update but value unchanged
                    while (affected == 0) {
                        affected = stmt.executeUpdate(
                                "insert into `" + MYSQL_DUMMY_TABLE + "` (`key`, value) values (" + key + "," + value +
                                        ") on duplicate key update value=" + value + ", updated_at=now()");
                        retry++;
                        // TODO: make "5" configurable
                        if (retry > 5) {
                            LOGGER.warn(
                                    "MySQL random dummy writes generated conflict with existing rows in {} consecutive attempts! This is super unlikely to occur, please investigate.",
                                    retry);
                        }
                    }
                }
            } else if (DBType.POSTGRESQL.name().equalsIgnoreCase(resource.getDbType())) {
                int helperTxnId;
                while (true) {
                    helperTxnId = random.nextInt();
                    boolean saved = resource.saveHelperTxnId(xaBranchXid, helperTxnId);
                    if (saved) {
                        break;
                    }
                }

                try (Connection helperConn = resource.getPgHelperConnection()) {
                    helperConn.setAutoCommit(false);

                    try (Statement helperStmt = helperConn.createStatement()) {
                        try (ResultSet rs = helperStmt.executeQuery(
                                "select count(*) from \"" + PG_DUMMY_TABLE + "\" where key=" + key)) {
                            if (rs.next()) {
                                rs.getInt(1); // to make sure read is executed in the DB
                            }
                        }

                        int ret = helperStmt.executeUpdate("prepare transaction '" + helperTxnId + "'");
                        if (ret != 0) {
                            // We don't know why this would happen (though programmatically possible) so we do not handle it.
                            throw new RuntimeException(String.format(
                                    "PostgreSQL txn prepare returned %d, which should be 0 instead",
                                    ret));
                        }
                    }
                }

                try (Statement stmt = createStatement()) {
                    int affected;
                    try {
                        affected = stmt.executeUpdate(
                                "insert into \"" + PG_DUMMY_TABLE + "\" (key, value) values (" + key + "," + value +
                                        ") on conflict (key) do update set value=" + value +
                                        ", updated_at=current_timestamp");
                    } catch (SQLException e) {
                        if ("40001".equals(e.getSQLState())) {
                            throw new SonataPgDummyWriteException(
                                    "PostgreSQL dummy write of global txn branch (" + xaBranchXid +
                                            ") failed due to serialization failure", e);
                        }

                        LOGGER.error("Unexpected SQLException while PG dummy write: " + e.getMessage());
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
                try {
                    // Though the outer txn manager (e.g., Spring) would roll back after catching later exception, we
                    // proactively roll back to allow the rollbackHelperTxn() routine to reuse the underlying txn.
                    originalConnection.rollback();
                    rollbackHelperTxn(xaBranchXid);
                } catch (XAException ignored) {
                    // On the RM side, a missing prepared helper txn is only caused by TM-initiated rollback. No action
                    // needed.
                }
            }
            forgetDummyKey(xaBranchXid);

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

}
