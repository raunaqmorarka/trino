/*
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
package io.trino.execution.executor.scheduler;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBlockingSchedulingQueue
{
    @Test
    public void testStartsTasksWhileSlotsAreFree()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G1", "T2", 2);
        assertThat(dispatcher.started()).containsExactly("T1");

        dispatcher.addSlot();
        queue.finish("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1", "T2");
        assertThat(queue.getTasks("G1")).containsExactly("T2");
        assertThat(dispatcher.rejected()).isEmpty();
    }

    @Test
    public void testDispatchRequestStartsRunnableTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        assertThat(dispatcher.started()).isEmpty();

        dispatcher.addSlot();
        queue.dispatch();
        assertThat(dispatcher.started()).containsExactly("T1");
    }

    @Test
    public void testRejectsTaskOfRemovedGroup()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        assertThat(queue.finishGroup("G1")).isEmpty();

        queue.enqueue("G1", "T1", 1);
        queue.block("G1", "T2", 1);
        queue.finish("G1", "T3", 1);
        assertThat(dispatcher.rejected()).containsExactly("T1", "T2");
        assertThat(dispatcher.started()).isEmpty();
        assertThat(queue.getTasks("G1")).isEmpty();
    }

    @Test
    public void testBlockedTaskStartsAfterEnqueue()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(1);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1");

        dispatcher.addSlot();
        queue.block("G1", "T1", 1);
        assertThat(dispatcher.started()).containsExactly("T1");
        assertThat(queue.getTasks("G1")).containsExactly("T1");

        queue.enqueue("G1", "T1", 0);
        assertThat(dispatcher.started()).containsExactly("T1", "T1");
    }

    @Test
    public void testFinishGroupGivesSlotToRemainingTask()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        queue.startGroup("G2");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G2", "T2", 2);

        dispatcher.addSlot();
        assertThat(queue.finishGroup("G1")).containsExactly("T1");
        assertThat(dispatcher.started()).containsExactly("T2");
        assertThat(dispatcher.rejected()).isEmpty();
    }

    @Test
    public void testDispatchesAgainWhenStartFails()
    {
        TestingDispatcher dispatcher = new TestingDispatcher(0);
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);

        queue.startGroup("G1");
        queue.enqueue("G1", "T1", 1);
        queue.enqueue("G1", "T2", 2);

        dispatcher.cancel("T1");
        dispatcher.addSlot();
        queue.dispatch();
        assertThat(dispatcher.started()).containsExactly("T2");
    }

    @Test
    @Timeout(30)
    public void testReadAppliesPendingUpdates()
            throws Exception
    {
        CountDownLatch lockHeld = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);
        CountDownLatch lockReleased = new CountDownLatch(1);
        CountDownLatch finishStart = new CountDownLatch(1);
        TestingDispatcher dispatcher = new TestingDispatcher(1)
        {
            @Override
            public boolean tryReserve()
            {
                if (!super.tryReserve()) {
                    return false;
                }
                lockHeld.countDown();
                awaitUninterruptibly(releaseLock);
                return true;
            }

            @Override
            public boolean start(String task)
            {
                lockReleased.countDown();
                awaitUninterruptibly(finishStart);
                return super.start(task);
            }
        };
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);
        queue.startGroup("G1");

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("lock-holder"));
        try {
            Future<?> lockHolder = executor.submit(() -> queue.enqueue("G1", "T1", 1));
            lockHeld.await();

            // the lock holder is the only thread that can apply this update
            queue.enqueue("G1", "T2", 2);
            releaseLock.countDown();
            lockReleased.await();

            assertThat(queue.getTasks("G1")).containsExactlyInAnyOrder("T1", "T2");

            finishStart.countDown();
            lockHolder.get();
            assertThat(dispatcher.started()).containsExactly("T1");
        }
        finally {
            releaseLock.countDown();
            finishStart.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    @Timeout(30)
    public void testLockHolderAppliesAllPendingUpdates()
            throws Exception
    {
        int pendingUpdates = 200;
        CountDownLatch lockHeld = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);
        TestingDispatcher dispatcher = new TestingDispatcher(1)
        {
            @Override
            public boolean tryReserve()
            {
                if (!super.tryReserve()) {
                    return false;
                }
                lockHeld.countDown();
                awaitUninterruptibly(releaseLock);
                return true;
            }
        };
        BlockingSchedulingQueue<String, String> queue = new BlockingSchedulingQueue<>(dispatcher, 1);
        queue.startGroup("G1");

        ExecutorService executor = newSingleThreadExecutor(daemonThreadsNamed("lock-holder"));
        try {
            Future<?> lockHolder = executor.submit(() -> queue.enqueue("G1", "T0", 0));
            lockHeld.await();

            for (int task = 1; task <= pendingUpdates; task++) {
                dispatcher.addSlot();
                queue.enqueue("G1", "T" + task, task);
            }
            releaseLock.countDown();
            lockHolder.get();

            assertThat(dispatcher.started())
                    .hasSize(pendingUpdates + 1)
                    .doesNotHaveDuplicates();
        }
        finally {
            releaseLock.countDown();
            executor.shutdownNow();
        }
    }

    private static class TestingDispatcher
            implements BlockingSchedulingQueue.Dispatcher<String>
    {
        private final AtomicInteger freeSlots;
        private final Set<String> cancelled = ConcurrentHashMap.newKeySet();
        private final List<String> started = new CopyOnWriteArrayList<>();
        private final List<String> rejected = new CopyOnWriteArrayList<>();

        TestingDispatcher(int slots)
        {
            freeSlots = new AtomicInteger(slots);
        }

        void addSlot()
        {
            freeSlots.incrementAndGet();
        }

        void cancel(String task)
        {
            cancelled.add(task);
        }

        List<String> started()
        {
            return ImmutableList.copyOf(started);
        }

        List<String> rejected()
        {
            return ImmutableList.copyOf(rejected);
        }

        @Override
        public boolean tryReserve()
        {
            while (true) {
                int slots = freeSlots.get();
                if (slots == 0) {
                    return false;
                }
                if (freeSlots.compareAndSet(slots, slots - 1)) {
                    return true;
                }
            }
        }

        @Override
        public boolean start(String task)
        {
            if (cancelled.contains(task)) {
                freeSlots.incrementAndGet();
                return false;
            }
            started.add(task);
            return true;
        }

        @Override
        public void reject(String task)
        {
            rejected.add(task);
        }
    }
}
