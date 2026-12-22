const tip = document.getElementById('tip');
document.addEventListener('pointermove', e => {
  const mark = e.target.closest?.('[data-tip]');
  tip.hidden = !mark;
  if (!mark) return;
  tip.textContent = mark.dataset.tip;
  tip.style.left = Math.max(8, Math.min(e.clientX + 14, innerWidth - tip.offsetWidth - 8)) + 'px';
  const below = e.clientY + 18;
  tip.style.top = (below + tip.offsetHeight > innerHeight ? e.clientY - tip.offsetHeight - 12 : below) + 'px';
});
const buttons = document.querySelectorAll('.filters button');
buttons.forEach(button => button.addEventListener('click', () => {
  buttons.forEach(b => b.setAttribute('aria-pressed', b === button));
  document.querySelectorAll('details').forEach(d => { d.hidden = button.value !== '' && !d.classList.contains(button.value); });
  document.querySelectorAll('section').forEach(s => { s.hidden = !s.querySelector('details:not([hidden])'); });
}));
