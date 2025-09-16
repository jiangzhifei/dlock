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
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mock;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.Lock;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@RunWith(MockitoJUnitRunner.class)
public class DistributedReadWriteLockTest {

    @Mock
    private DLockProcessor lockProcessor;

    private ReadWriteLock readWriteLock;

    @Before
    public void setup() {
        DLockConfig lockConfig = new DLockConfig("RW_LOCK", "TEST", 5000, TimeUnit.MILLISECONDS);
        readWriteLock = new DistributedReadWriteLock(lockConfig, lockProcessor);
    }

    @Test
    public void testSimpleWriteLock() {
        Lock writeLock = readWriteLock.writeLock();
        // Simulate successful lock and unlock
        when(lockProcessor.eval(anyString(), anyList(), anyList()))
            .thenReturn(1L) // acquire
            .thenReturn(0L); // release

        writeLock.lock();
        writeLock.unlock();
        // Test completes if no deadlock or exception occurs
    }

    @Test
    public void testSimpleReadLock() {
        Lock readLock = readWriteLock.readLock();
        // Simulate successful lock and unlock
        when(lockProcessor.eval(anyString(), anyList(), anyList()))
            .thenReturn(1L) // acquire
            .thenReturn(0L); // release

        readLock.lock();
        readLock.unlock();
        // Test completes if no deadlock or exception occurs
    }

    @Test
    public void testWriteLockBlocksReadLock() throws InterruptedException {
        Lock writeLock = readWriteLock.writeLock();
        Lock readLock = readWriteLock.readLock();
        AtomicBoolean readLockAcquired = new AtomicBoolean(false);

        // Writer acquires the lock
        when(lockProcessor.eval(anyString(), anyList(), anyList())).thenReturn(1L);
        writeLock.lock();

        // Now, when reader tries, it should fail (return 0)
        // And when writer releases, it succeeds (return 0)
        // And when reader tries again, it succeeds (return 1)
        when(lockProcessor.eval(anyString(), anyList(), anyList()))
            .thenReturn(0L)  // read lock fails
            .thenReturn(0L)  // write lock releases
            .thenReturn(1L); // read lock acquires

        Thread t = new Thread(() -> {
            readLock.lock(); // This will block until write lock is released
            readLockAcquired.set(true);
            readLock.unlock();
        });
        t.start();

        Thread.sleep(200); // Give the thread time to block
        Assert.assertFalse("Read lock should not be acquired while write lock is held", readLockAcquired.get());

        writeLock.unlock();
        t.join(1000); // Wait for the thread to finish
        Assert.assertTrue("Read lock should be acquired after write lock is released", readLockAcquired.get());
    }

    @Test
    public void testReadLockBlocksWriteLock() throws InterruptedException {
        Lock writeLock = readWriteLock.writeLock();
        Lock readLock = readWriteLock.readLock();
        AtomicBoolean writeLockAcquired = new AtomicBoolean(false);

        // Reader acquires the lock
        when(lockProcessor.eval(anyString(), anyList(), anyList())).thenReturn(1L);
        readLock.lock();

        // Now, when writer tries, it should fail (return 0)
        when(lockProcessor.eval(anyString(), anyList(), anyList())).thenReturn(0L);
        // When reader releases, it succeeds (return 0)
        // And when writer tries again, it succeeds (return 1)
        // Also mock isLockFree for the retry thread
        when(lockProcessor.isLockFree(anyString())).thenReturn(false, true);

        Thread t = new Thread(() -> {
            writeLock.lock(); // This will block
            writeLockAcquired.set(true);
            writeLock.unlock();
        });
        t.start();

        Thread.sleep(200);
        Assert.assertFalse("Write lock should not be acquired while read lock is held", writeLockAcquired.get());

        readLock.unlock();

        // After unlock, the writer thread should be unparked and acquire the lock
        when(lockProcessor.eval(anyString(), anyList(), anyList())).thenReturn(1L);

        t.join(1000);
        Assert.assertTrue("Write lock should be acquired after read lock is released", writeLockAcquired.get());
    }

    @Test
    public void testMultipleReadersAllowed() throws InterruptedException {
        Lock readLock1 = readWriteLock.readLock();
        Lock readLock2 = readWriteLock.readLock();

        // Simulate both read locks being acquired successfully
        when(lockProcessor.eval(anyString(), anyList(), anyList())).thenReturn(1L, 2L);

        final CountDownLatch latch = new CountDownLatch(2);

        Thread t1 = new Thread(() -> {
            readLock1.lock();
            latch.countDown();
            readLock1.unlock();
        });

        Thread t2 = new Thread(() -> {
            readLock2.lock();
            latch.countDown();
            readLock2.unlock();
        });

        t1.start();
        t2.start();

        boolean completed = latch.await(2, TimeUnit.SECONDS);
        Assert.assertTrue("Both threads should acquire read locks concurrently", completed);
    }
}
