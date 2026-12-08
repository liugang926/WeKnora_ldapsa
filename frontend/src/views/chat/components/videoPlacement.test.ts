import { strict as assert } from 'node:assert'
import { test } from 'node:test'
import { locateVideoMentionIndices as match } from './videoPlacement'

test('short name cannot borrow a longer filename', () => {
  assert.deepEqual(match(['Xdemo.mp4', 'demo.mp4'], ['demo.mp4','Xdemo.mp4']), [1,0])
  assert.deepEqual(match(['测试demo.mp4', 'Xdemo.mp4', 'demo.mp4.zip'], ['demo.mp4']), [undefined])
})

test('formatted Chinese gallery names bind to their corresponding list items', () => {
  const names = ['双臂安装视频教程(新款支架)-CH.mp4','Marvin双臂安装+接线演示260302.mp4']
  const labels = ['双臂安装视频教程（新款支架）-CH.mp4（245.2 MB）','Marvin 双臂安装+接线演示 260302.mp4（476.4 MB，旧款支架）']
  assert.deepEqual(match(labels, names), [0,1])
  assert.deepEqual(match(['demo.mp4'], ['demo.mp4', 'Demo.mp4']), [undefined,undefined])
  assert.deepEqual(match(['demo.mp4 / clip.mp4'], ['demo.mp4', 'clip.mp4']), [0,0])
})

test('formatting spaces inside a known longer title do not create a separate short title', () => {
  const labels = ['X demo.mp4', 'X demo.mp4', 'demo.mp4']
  assert.deepEqual(match(labels, ['Xdemo.mp4', 'demo.mp4']), [0, 2])
  assert.deepEqual(match(labels, ['demo.mp4', 'Xdemo.mp4']), [2, 0])
  assert.deepEqual(match(['X demo.mp4 / demo.mp4'], ['demo.mp4', 'Xdemo.mp4']), [0, 0])
  assert.deepEqual(match(['X demo.mp4'], ['Xdemo.mp4', 'xDemo.mp4', 'demo.mp4']), [undefined, undefined, undefined])
})
