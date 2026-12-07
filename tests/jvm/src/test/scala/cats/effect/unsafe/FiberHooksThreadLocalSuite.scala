/*
 * Copyright 2020-2025 Typelevel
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

package cats.effect
package unsafe

import java.util.concurrent.atomic.AtomicInteger

class FiberHooksThreadLocalSuite extends BaseSuite {
  import FiberHooksSuite._

  real("tracking is active throughout user hook callbacks") {
    IOLocal("default").flatMap { tag =>
      val violations = new AtomicInteger
      val resumes = new AtomicInteger
      val suspends = new AtomicInteger
      val hook = new FiberHooks {
        def onResume(locals: FiberLocals): AnyRef = {
          resumes.incrementAndGet()
          if (IOFiber.currentIOFiber() ne locals) violations.incrementAndGet(): Unit
          if (tag.unsafeThreadLocal().get() != locals.getLocal(tag))
            violations.incrementAndGet(): Unit
          null
        }

        def onLocalsChange(locals: FiberLocals): Unit =
          if (IOFiber.currentIOFiber() ne locals) violations.incrementAndGet(): Unit

        def onSuspend(token: AnyRef): Unit = {
          if (!IORuntime.isUnderFiberContext()) violations.incrementAndGet(): Unit
          suspends.incrementAndGet()
          ()
        }
      }

      singleThreadRuntime(List(hook), _.printStackTrace()).use {
        case (rt, ec) =>
          on(rt)(tag.set("changed") >> IO.cede >> tag.get) >>
            // This executor has no other fibers, so its queued task follows slice cleanup.
            onExecutor(ec) {
              assert(resumes.get() > 0)
              assertEquals(suspends.get(), resumes.get())
              assertEquals(violations.get(), 0)
              assert(!IORuntime.isUnderFiberContext())
            }
      }
    }
  }

  real("inline synchronous execution restores the caller and transfers its locals") {
    Resource
      .make(IO(IORuntime.builder().setCompute(SynchronousEC, () => ()).build()))(rt =>
        IO(rt.shutdown()))
      .use { inline =>
        IOLocal("default").flatMap { local =>
          local.set("outer") >> IO {
            val outer = IOFiber.currentIOFiber()
            assert(outer ne null)
            val inner = local.set("inner") >> IO {
              assert(IOFiber.currentIOFiber() ne outer)
              assertEquals(local.unsafeThreadLocal().get(), "inner")
            }
            inner.unsafeRunSync()(inline)
            assert(IOFiber.currentIOFiber() eq outer)
            assertEquals(local.unsafeThreadLocal().get(), "inner")
          } >> local.get.map(value => assertEquals(value, "inner"))
        }
      }
  }

  real("unsafeThreadLocal writes notify hooks") {
    IOLocal[String]("default").flatMap { tag =>
      val rec = new Recorder(tag)
      singleThreadRuntime(List(rec), _.printStackTrace()).use {
        case (rt, ec) =>
          on(rt)(IO {
            val tl = tag.unsafeThreadLocal()
            tl.set("changed")
            assertEquals(rec.currentTag, "changed")
            tl.remove()
            assertEquals(rec.currentTag, "default")
          } >> tag.get.map(value => assertEquals(value, "default"))) >> onExecutor(ec) {
            assertEquals(rec.changes.get(), 2)
            assertEquals(rec.suspends.get(), 1)
            assertEquals(rec.currentTag, null)
          }
      }
    }
  }

}
