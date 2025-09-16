/*
 * Copyright (c) 2017 Baidu, Inc. All Rights Reserve.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.baidu.fsg.dlock;

import com.baidu.fsg.dlock.domain.DLockConfig;
import com.baidu.fsg.dlock.processor.DLockProcessor;
import com.baidu.fsg.dlock.utils.NetUtils;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReadWriteLock;

/**
 * A distributed, reentrant read-write lock implementation based on Redis.
 * This implementation is adapted from the original {@link DistributedReentrantLock}
 * and the JDK's {@code ReentrantReadWriteLock}.
 *
 * @author Jules (AI Assistant)
 * @author yutianbao
 */
public class DistributedReadWriteLock implements ReadWriteLock {

    private final ReadLock readLock;
    private final WriteLock writeLock;

    final DLockConfig lockConfig;
    final DLockProcessor lockProcessor;
    final Sync sync;

    // Lua scripts loaded from resources
    private static final String SCRIPT_ACQUIRE_READ = loadScript("acquire_read.lua");
    private static final String SCRIPT_RELEASE_READ = loadScript("release_read.lua");
    private static final String SCRIPT_ACQUIRE_WRITE = loadScript("acquire_write.lua");
    private static final String SCRIPT_RELEASE_WRITE = loadScript("release_write.lua");

    public DistributedReadWriteLock(DLockConfig lockConfig, DLockProcessor lockProcessor) {
        this.lockConfig = lockConfig;
        this.lockProcessor = lockProcessor;
        this.sync = new NonfairSync();
        this.readLock = new ReadLock(this);
        this.writeLock = new WriteLock(this);
    }

    private static String loadScript(String scriptName) {
        try (InputStream is = DistributedReadWriteLock.class.getResourceAsStream("lua/" + scriptName)) {
            if (is == null) throw new IOException("Script not found: " + scriptName);
            byte[] bytes = new byte[is.available()];
            is.read(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load Lua script: " + scriptName, e);
        }
    }

    @Override
    public Lock readLock() {
        return readLock;
    }

    @Override
    public Lock writeLock() {
        return writeLock;
    }

    static final class Node {
        final AtomicReference<Node> prev = new AtomicReference<>();
        final AtomicReference<Node> next = new AtomicReference<>();
        final Thread thread;
        final boolean isShared; // true for read, false for write
        Node(Thread thread, boolean isShared) {
            this.thread = thread;
            this.isShared = isShared;
        }
    }

    abstract class Sync {
        private final AtomicReference<Node> head = new AtomicReference<>();
        private final AtomicReference<Node> tail = new AtomicReference<>();
        private final AtomicReference<RetryLockThread> retryLockRef = new AtomicReference<>();
        private final AtomicReference<ExpandLockLeaseThread> expandLockRef = new AtomicReference<>();

        private Thread exclusiveOwnerThread;
        private int writeHoldCount;

        private final ThreadLocal<Integer> readHoldCount = new ThreadLocal<>();
        private volatile int readLockCount;

        protected final boolean tryAcquireWrite() {
            Thread current = Thread.currentThread();
            if (current == this.exclusiveOwnerThread) {
                writeHoldCount++;
                return true;
            }

            if (this.exclusiveOwnerThread != null || this.readLockCount > 0) {
                return false;
            }

            Object res = lockProcessor.eval(SCRIPT_ACQUIRE_WRITE,
                Collections.singletonList(lockConfig.getLockUniqueKey()),
                Arrays.asList(generateLocker(), String.valueOf(lockConfig.getMillisLease())));

            if (res instanceof Number && ((Number) res).longValue() == 1) {
                this.exclusiveOwnerThread = current;
                this.writeHoldCount = 1;
                startThreads();
                return true;
            }
            return false;
        }

        protected final boolean tryReleaseWrite() {
            if (Thread.currentThread() != this.exclusiveOwnerThread) {
                throw new IllegalMonitorStateException();
            }
            writeHoldCount--;
            if (writeHoldCount > 0) {
                return false; // Still held
            }

            Object res = lockProcessor.eval(SCRIPT_RELEASE_WRITE,
                Collections.singletonList(lockConfig.getLockUniqueKey()),
                Collections.singletonList(generateLocker()));

            if (res != null) {
                this.exclusiveOwnerThread = null;
                shutdownThreads();
                unparkSuccessors();
                return true; // Released
            }
            return false;
        }

        protected final int tryAcquireRead() {
            Thread current = Thread.currentThread();
            if (this.exclusiveOwnerThread != null && this.exclusiveOwnerThread != current) {
                return -1; // Held by writer
            }
            if (this.exclusiveOwnerThread == current) {
                Integer rhc = readHoldCount.get();
                readHoldCount.set(rhc == null ? 1 : rhc + 1);
                readLockCount++;
                return 1;
            }
            Integer rhc = readHoldCount.get();
            if (rhc != null && rhc > 0) {
                readHoldCount.set(rhc + 1);
                readLockCount++;
                return 1;
            }

            Object res = lockProcessor.eval(SCRIPT_ACQUIRE_READ,
                Collections.singletonList(lockConfig.getLockUniqueKey()),
                Arrays.asList(generateLocker(), String.valueOf(lockConfig.getMillisLease())));

            if (res instanceof Number && ((Number) res).longValue() > 0) {
                readHoldCount.set(1);
                readLockCount++;
                startThreads();
                return 1;
            }
            return -1;
        }

        protected final boolean tryReleaseRead() {
            Thread current = Thread.currentThread();
            Integer rhc = readHoldCount.get();
            if (rhc == null || rhc == 0) {
                throw new IllegalMonitorStateException();
            }

            rhc--;
            readHoldCount.set(rhc);
            readLockCount--;

            if (rhc > 0) {
                return false;
            }
            if (exclusiveOwnerThread == current) {
                return false;
            }

            Object res = lockProcessor.eval(SCRIPT_RELEASE_READ,
                Collections.singletonList(lockConfig.getLockUniqueKey()),
                Collections.singletonList(generateLocker()));

            if (res instanceof Number && ((Number) res).longValue() == 0) {
                shutdownThreads();
                unparkSuccessors();
            }
            return true;
        }

        final void acquireQueued(final Node node) {
            for (;;) {
                final Node p = node.prev.get();
                if (p == head.get()) {
                    if (node.isShared) {
                        if (tryAcquireRead() >= 0) {
                            setHeadAndPropagate(node);
                            p.next.set(null);
                            break;
                        }
                    } else {
                        if (tryAcquireWrite()) {
                            head.set(node);
                            p.next.set(null);
                            break;
                        }
                    }
                }
                if (shouldParkAfterFailedAcquire(p, node))
                    LockSupport.park(this);
            }
        }

        private boolean shouldParkAfterFailedAcquire(Node pred, Node node) {
            startRetryThread();
            return true;
        }

        private void setHeadAndPropagate(Node node) {
            head.set(node);
            unparkSuccessors();
        }

        private void unparkSuccessors() {
            Node h = head.get();
            if (h != null) {
                Node s = h.next.get();
                // If the next waiter is a reader, unpark it. That thread, upon acquiring the lock,
                // will then unpark the next reader, creating a cascading wake-up.
                // If the next is a writer, just unpark it.
                if (s != null && s.thread != null) {
                    LockSupport.unpark(s.thread);
                }
            }
        }

        private Node addWaiter(boolean isShared) {
            Node node = new Node(Thread.currentThread(), isShared);
            Node pred = tail.get();
            if (pred != null) {
                node.prev.set(pred);
                if (tail.compareAndSet(pred, node)) {
                    pred.next.set(node);
                    return node;
                }
            }
            enq(node);
            return node;
        }

        private Node enq(final Node node) {
            for (;;) {
                Node t = tail.get();
                if (t == null) {
                    Node h = new Node(null, false);
                    h.next.set(node);
                    node.prev.set(h);
                    if (head.compareAndSet(null, h)) {
                        tail.set(node);
                        return h;
                    }
                } else {
                    node.prev.set(t);
                    if (tail.compareAndSet(t, node)) {
                        t.next.set(node);
                        return t;
                    }
                }
            }
        }

        abstract class LockThread extends Thread {
            final Object sync = new Object();
            final int delay;
            final int retryInterval;
            final AtomicInteger startState = new AtomicInteger(0);
            private boolean shouldShutdown = false;

            LockThread(String name, int delay, int retryInterval) {
                setDaemon(true);
                this.delay = delay;
                this.retryInterval = retryInterval;
                setName(name + "-" + getId());
            }

            @Override
            public void run() {
                while (!shouldShutdown) {
                    synchronized (sync) {
                        try {
                            execute();
                            sync.wait(retryInterval);
                        } catch (InterruptedException e) {
                            shouldShutdown = true;
                        }
                    }
                }
                beforeShutdown();
            }

            abstract void execute() throws InterruptedException;
            void beforeShutdown() {}
        }

        private class ExpandLockLeaseThread extends LockThread {
            ExpandLockLeaseThread(int delay, int retryInterval) {
                super("RW-ExpandLockLeaseThread", delay, retryInterval);
            }
            @Override
            void execute() {
                if (exclusiveOwnerThread != null) {
                    lockProcessor.eval(SCRIPT_ACQUIRE_WRITE,
                        Collections.singletonList(lockConfig.getLockUniqueKey()),
                        Arrays.asList(generateLocker(), String.valueOf(lockConfig.getMillisLease())));
                } else if (readLockCount > 0) {
                     lockProcessor.eval(SCRIPT_ACQUIRE_READ,
                        Collections.singletonList(lockConfig.getLockUniqueKey()),
                        Arrays.asList(generateLocker(), String.valueOf(lockConfig.getMillisLease())));
                }
            }
             @Override
            void beforeShutdown() {
                expandLockRef.compareAndSet(this, null);
            }
        }

        private class RetryLockThread extends LockThread {
            RetryLockThread(int delay, int retryInterval) {
                super("RW-RetryLockThread", delay, retryInterval);
            }
            @Override
            void execute() {
                if (lockProcessor.isLockFree(lockConfig.getLockUniqueKey())) {
                    unparkSuccessors();
                }
            }
            @Override
            void beforeShutdown() {
                retryLockRef.compareAndSet(this, null);
            }
        }

        private void startThreads() {
            startExpandLockLeaseThread();
            shutdownRetryThread();
        }

        private void shutdownThreads() {
            shutdownExpandThread();
        }

        private void startExpandLockLeaseThread() {
            ExpandLockLeaseThread t = expandLockRef.get();
            if (t == null || t.getState() == Thread.State.TERMINATED) {
                int retryInterval = (int) (lockConfig.getMillisLease() * 0.75);
                expandLockRef.compareAndSet(t, new ExpandLockLeaseThread(1, retryInterval));
                t = expandLockRef.get();
                if (t.startState.compareAndSet(0, 1)) {
                    t.start();
                }
            }
        }

        private void shutdownExpandThread() {
            ExpandLockLeaseThread t = expandLockRef.get();
            if (t != null && t.isAlive()) {
                t.interrupt();
            }
        }

        private void startRetryThread() {
            RetryLockThread t = retryLockRef.get();
            if (t == null || t.getState() == Thread.State.TERMINATED) {
                retryLockRef.compareAndSet(t, new RetryLockThread((int) (lockConfig.getMillisLease() / 10), (int) (lockConfig.getMillisLease() / 6)));
                t = retryLockRef.get();
                if (t.startState.compareAndSet(0, 1)) {
                    t.start();
                }
            }
        }

        private void shutdownRetryThread() {
            RetryLockThread t = retryLockRef.get();
            if (t != null && t.isAlive()) {
                t.interrupt();
            }
        }

        private String generateLocker() {
            return NetUtils.getLocalAddress() + "-" + Thread.currentThread().getId();
        }
    }

    final class NonfairSync extends Sync {
        // Add non-fair specific logic here if any in the future
    }

    public class ReadLock implements Lock {
        private final Sync sync;
        public ReadLock(DistributedReadWriteLock lock) { this.sync = lock.sync; }
        @Override public void lock() { sync.acquireQueued(sync.addWaiter(true)); }
        @Override public boolean tryLock() { return sync.tryAcquireRead() >= 0; }
        @Override public void unlock() { sync.tryReleaseRead(); }
        @Override public Condition newCondition() { throw new UnsupportedOperationException(); }
        @Override public void lockInterruptibly() { throw new UnsupportedOperationException(); }
        @Override public boolean tryLock(long time, TimeUnit unit) { throw new UnsupportedOperationException(); }
    }

    public class WriteLock implements Lock {
        private final Sync sync;
        public WriteLock(DistributedReadWriteLock lock) { this.sync = lock.sync; }
        @Override public void lock() { sync.acquireQueued(sync.addWaiter(false)); }
        @Override public boolean tryLock() { return sync.tryAcquireWrite(); }
        @Override public void unlock() { sync.tryReleaseWrite(); }
        @Override public Condition newCondition() { throw new UnsupportedOperationException(); }
        @Override public void lockInterruptibly() { throw new UnsupportedOperationException(); }
        @Override public boolean tryLock(long time, TimeUnit unit) { throw new UnsupportedOperationException(); }
    }
}
